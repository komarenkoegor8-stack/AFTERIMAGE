//! Operating-system integrations, kept behind platform-facing APIs.

use afterimage_core::{
    ProcessAccess, ProcessIdentity, ProcessSnapshot, TcpConnection, TcpConnectionIdentity,
    TcpFamily, TcpState,
};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

/// Reads process state through sysinfo while keeping its mutable system cache between refreshes.
pub struct SysinfoProcessSource {
    system: System,
}

impl SysinfoProcessSource {
    /// Creates a process source with an empty system cache. The first CPU sample is provisional.
    pub fn new() -> Result<Self, String> {
        System::new()
            .map(|system| Self { system })
            .map_err(|error| error.to_string())
    }

    /// Refreshes process metadata and returns the processes visible to the current user.
    pub fn refresh(&mut self) -> Vec<ProcessSnapshot> {
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            ProcessRefreshKind::nothing()
                .with_cpu()
                .with_memory()
                .with_exe(UpdateKind::OnlyIfNotSet),
        );

        self.system
            .processes()
            .iter()
            .map(|(pid, process)| {
                let executable_path = process.exe().map(ToOwned::to_owned);
                ProcessSnapshot {
                    identity: ProcessIdentity {
                        pid: pid.as_u32(),
                        start_time: process.start_time(),
                    },
                    parent_pid: process.parent().map(|parent| parent.as_u32()),
                    name: process.name().to_string_lossy().into_owned(),
                    access: if executable_path.is_some() {
                        ProcessAccess::Complete
                    } else {
                        ProcessAccess::Partial
                    },
                    executable_path,
                    cpu_usage_percent: process.cpu_usage(),
                    memory_bytes: process.memory(),
                }
            })
            .collect()
    }
}

/// One Windows TCP-table inventory. Warnings are per address family; a failed family is not an empty table.
#[derive(Debug, Default)]
pub struct TcpTableSnapshot {
    pub connections: Vec<TcpConnection>,
    pub warnings: Vec<TcpTableWarning>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpTableWarning {
    pub family: Option<TcpFamily>,
    pub message: String,
}

/// Queries Windows IP Helper owner-PID TCP tables without inspecting packet contents.
#[derive(Debug, Default, Clone, Copy)]
pub struct TcpTableSource;

impl TcpTableSource {
    pub fn new() -> Self {
        Self
    }

    /// Reads IPv4 and IPv6 TCP endpoints. One family can fail while the other remains available.
    pub fn refresh(&mut self) -> TcpTableSnapshot {
        #[cfg(windows)]
        {
            windows_tcp::refresh()
        }
        #[cfg(not(windows))]
        {
            TcpTableSnapshot {
                connections: Vec::new(),
                warnings: vec![
                    "Windows IP Helper TCP tables are only available on Windows.".into(),
                ],
            }
        }
    }
}

#[cfg(windows)]
mod windows_tcp {
    use super::*;
    use std::{
        io,
        mem::{offset_of, size_of},
        net::{IpAddr, Ipv4Addr, Ipv6Addr},
        ptr,
    };
    use windows::Win32::{
        NetworkManagement::IpHelper::{
            GetExtendedTcpTable, MIB_TCP6ROW_OWNER_PID, MIB_TCPROW_OWNER_PID,
            TCP_TABLE_OWNER_PID_ALL,
        },
        Networking::WinSock::{AF_INET, AF_INET6},
    };

    const ERROR_INSUFFICIENT_BUFFER: u32 = 122;
    const MAX_TABLE_ATTEMPTS: usize = 4;

    pub(super) fn refresh() -> TcpTableSnapshot {
        let mut result = TcpTableSnapshot::default();
        match query_ipv4() {
            Ok(mut rows) => result.connections.append(&mut rows),
            Err(error) => result.warnings.push(TcpTableWarning {
                family: Some(TcpFamily::Ipv4),
                message: error,
            }),
        }
        match query_ipv6() {
            Ok(mut rows) => result.connections.append(&mut rows),
            Err(error) => result.warnings.push(TcpTableWarning {
                family: Some(TcpFamily::Ipv6),
                message: error,
            }),
        }
        result.connections.sort_by(|a, b| {
            a.identity
                .family
                .cmp(&b.identity.family)
                .then_with(|| {
                    a.identity
                        .local_addr
                        .to_string()
                        .cmp(&b.identity.local_addr.to_string())
                })
                .then(a.identity.local_port.cmp(&b.identity.local_port))
                .then(a.identity.owning_pid.cmp(&b.identity.owning_pid))
        });
        result
    }

    fn query_ipv4() -> Result<Vec<TcpConnection>, String> {
        let rows = query_rows::<MIB_TCPROW_OWNER_PID>(
            u32::from(AF_INET.0),
            offset_of!(
                windows::Win32::NetworkManagement::IpHelper::MIB_TCPTABLE_OWNER_PID,
                table
            ),
        )?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let local_port = network_port(row.dwLocalPort);
                let remote_port = network_port(row.dwRemotePort);
                TcpConnection {
                    identity: TcpConnectionIdentity {
                        family: TcpFamily::Ipv4,
                        local_addr: IpAddr::V4(Ipv4Addr::from(row.dwLocalAddr.to_ne_bytes())),
                        local_scope_id: 0,
                        local_port,
                        remote_addr: IpAddr::V4(Ipv4Addr::from(row.dwRemoteAddr.to_ne_bytes())),
                        remote_scope_id: 0,
                        remote_port,
                        owning_pid: (row.dwOwningPid != 0).then_some(row.dwOwningPid),
                    },
                    state: tcp_state(row.dwState),
                }
            })
            .collect())
    }

    fn query_ipv6() -> Result<Vec<TcpConnection>, String> {
        let rows = query_rows::<MIB_TCP6ROW_OWNER_PID>(
            u32::from(AF_INET6.0),
            offset_of!(
                windows::Win32::NetworkManagement::IpHelper::MIB_TCP6TABLE_OWNER_PID,
                table
            ),
        )?;
        Ok(rows
            .into_iter()
            .map(|row| TcpConnection {
                identity: TcpConnectionIdentity {
                    family: TcpFamily::Ipv6,
                    local_addr: IpAddr::V6(Ipv6Addr::from(row.ucLocalAddr)),
                    local_scope_id: u32::from_be(row.dwLocalScopeId),
                    local_port: network_port(row.dwLocalPort),
                    remote_addr: IpAddr::V6(Ipv6Addr::from(row.ucRemoteAddr)),
                    remote_scope_id: u32::from_be(row.dwRemoteScopeId),
                    remote_port: network_port(row.dwRemotePort),
                    owning_pid: (row.dwOwningPid != 0).then_some(row.dwOwningPid),
                },
                state: tcp_state(row.dwState),
            })
            .collect())
    }

    fn network_port(value: u32) -> u16 {
        u16::from_be(value as u16)
    }

    fn tcp_state(value: u32) -> TcpState {
        match value {
            1 => TcpState::Closed,
            2 => TcpState::Listen,
            3 => TcpState::SynSent,
            4 => TcpState::SynReceived,
            5 => TcpState::Established,
            6 => TcpState::FinWait1,
            7 => TcpState::FinWait2,
            8 => TcpState::CloseWait,
            9 => TcpState::Closing,
            10 => TcpState::LastAck,
            11 => TcpState::TimeWait,
            12 => TcpState::DeleteTcb,
            other => TcpState::Unknown(other),
        }
    }

    fn query_rows<Row: Copy>(address_family: u32, table_offset: usize) -> Result<Vec<Row>, String> {
        let mut byte_count = 0u32;
        // SAFETY: Null output is the documented size-query form; byte_count is a valid writable pointer.
        let status = unsafe {
            GetExtendedTcpTable(
                None,
                &mut byte_count,
                false,
                address_family,
                TCP_TABLE_OWNER_PID_ALL,
                0,
            )
        };
        if status != 0 && status != ERROR_INSUFFICIENT_BUFFER {
            return Err(io::Error::from_raw_os_error(status as i32).to_string());
        }
        if status == 0 && byte_count == 0 {
            return Ok(Vec::new());
        }

        for _ in 0..MAX_TABLE_ATTEMPTS {
            let word_size = size_of::<usize>() as u32;
            let word_count = byte_count.div_ceil(word_size) as usize;
            let mut buffer = vec![0usize; word_count];
            let mut actual_size = byte_count;
            // SAFETY: buffer is suitably aligned and writable for its allocated size. The API updates
            // actual_size and writes only the returned table; byte_count growth is retried below.
            let status = unsafe {
                GetExtendedTcpTable(
                    Some(buffer.as_mut_ptr().cast()),
                    &mut actual_size,
                    false,
                    address_family,
                    TCP_TABLE_OWNER_PID_ALL,
                    0,
                )
            };
            if status == ERROR_INSUFFICIENT_BUFFER {
                byte_count = actual_size.max(byte_count.saturating_mul(2)).max(4);
                continue;
            }
            if status != 0 {
                return Err(io::Error::from_raw_os_error(status as i32).to_string());
            }

            let allocated_bytes = buffer.len().saturating_mul(word_size as usize);
            let base = buffer.as_ptr().cast::<u8>();
            if actual_size as usize > allocated_bytes || actual_size < size_of::<u32>() as u32 {
                return Err("IP Helper returned an invalid TCP table size".into());
            }
            // SAFETY: the successful call returned at least a DWORD count at the start of the buffer.
            let count = unsafe { ptr::read_unaligned(base.cast::<u32>()) as usize };
            let rows_size = count
                .checked_mul(size_of::<Row>())
                .and_then(|n| table_offset.checked_add(n))
                .ok_or_else(|| "TCP table size overflow".to_string())?;
            if rows_size > actual_size as usize {
                return Err("IP Helper returned a truncated TCP table".into());
            }
            let mut rows = Vec::with_capacity(count);
            for index in 0..count {
                let offset = table_offset + index * size_of::<Row>();
                // SAFETY: bounds were checked above. Unaligned reads tolerate SDK table padding.
                rows.push(unsafe { ptr::read_unaligned(base.add(offset).cast::<Row>()) });
            }
            return Ok(rows);
        }
        Err("TCP table kept changing while it was being read".into())
    }

    #[cfg(test)]
    mod tests {
        use super::{network_port, tcp_state};
        use afterimage_core::TcpState;

        #[test]
        fn decodes_network_order_ports_and_tcp_states() {
            assert_eq!(network_port(0x5000), 80);
            assert_eq!(tcp_state(5), TcpState::Established);
            assert_eq!(tcp_state(99), TcpState::Unknown(99));
        }
    }
}

#[cfg(test)]
mod tcp_table_tests {
    use super::TcpTableSource;

    #[cfg(windows)]
    #[test]
    fn current_windows_ip_helper_tcp_tables_are_queryable() {
        let snapshot = TcpTableSource::new().refresh();
        eprintln!(
            "Windows TCP validation: {} endpoint(s), warnings: {:?}",
            snapshot.connections.len(),
            snapshot.warnings
        );
        assert!(
            snapshot.warnings.len() < 2,
            "both IPv4 and IPv6 IP Helper queries failed"
        );
    }

    #[test]
    fn non_windows_source_reports_unsupported_without_fabricating_connections() {
        #[cfg(not(windows))]
        {
            let snapshot = TcpTableSource::new().refresh();
            assert!(snapshot.connections.is_empty());
            assert_eq!(snapshot.warnings.len(), 1);
        }
    }
}
