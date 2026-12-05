//! Rendering-independent live graph model and force-directed layout.

use afterimage_core::{
    FileActivityKind, FileEvent, ProcessIdentity, ProcessSnapshot, TcpConnection,
    TcpConnectionIdentity, TcpFamily, TcpState,
};
use std::collections::{HashMap, HashSet};

/// A small renderer-independent 2D vector.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Vec2 {
    pub x: f32,
    pub y: f32,
}

impl Vec2 {
    pub const ZERO: Self = Self { x: 0.0, y: 0.0 };
    pub const fn new(x: f32, y: f32) -> Self {
        Self { x, y }
    }
    pub fn length(self) -> f32 {
        (self.x * self.x + self.y * self.y).sqrt()
    }
    fn normalized(self) -> Self {
        let len = self.length().max(0.001);
        Self::new(self.x / len, self.y / len)
    }
}

impl std::ops::Add for Vec2 {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        Self::new(self.x + rhs.x, self.y + rhs.y)
    }
}
impl std::ops::AddAssign for Vec2 {
    fn add_assign(&mut self, rhs: Self) {
        self.x += rhs.x;
        self.y += rhs.y;
    }
}
impl std::ops::Sub for Vec2 {
    type Output = Self;
    fn sub(self, rhs: Self) -> Self {
        Self::new(self.x - rhs.x, self.y - rhs.y)
    }
}
impl std::ops::SubAssign for Vec2 {
    fn sub_assign(&mut self, rhs: Self) {
        self.x -= rhs.x;
        self.y -= rhs.y;
    }
}
impl std::ops::Mul<f32> for Vec2 {
    type Output = Self;
    fn mul(self, rhs: f32) -> Self {
        Self::new(self.x * rhs, self.y * rhs)
    }
}
impl std::ops::MulAssign<f32> for Vec2 {
    fn mul_assign(&mut self, rhs: f32) {
        self.x *= rhs;
        self.y *= rhs;
    }
}

/// Stable node identity across collector refreshes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GraphNodeId {
    Application(String),
    Process(ProcessIdentity),
    Endpoint(EndpointNodeId),
    Folder(std::path::PathBuf),
    File(std::path::PathBuf),
    Host(std::net::IpAddr),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EndpointNodeId {
    pub family: TcpFamily,
    pub address: std::net::IpAddr,
    pub scope_id: u32,
    pub port: u16,
    pub role: EndpointRole,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EndpointRole {
    Local { owning_pid: Option<u32> },
    Remote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphNodeKind {
    Application,
    Process,
    Endpoint,
    Folder,
    File,
    Host,
}

#[derive(Debug, Clone)]
pub struct GraphNode {
    pub id: GraphNodeId,
    pub kind: GraphNodeKind,
    pub label: String,
    pub details: String,
    pub position: Vec2,
    pub velocity: Vec2,
    pub pinned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GraphEdgeKind {
    ParentChild,
    Runs,
    OwnsEndpoint,
    ObservedTcp(TcpState),
    Contains,
    ConnectsTo,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GraphEdge {
    pub from: GraphNodeId,
    pub to: GraphNodeId,
    pub kind: GraphEdgeKind,
}

#[derive(Debug, Default, Clone)]
pub struct GraphModel {
    pub nodes: HashMap<GraphNodeId, GraphNode>,
    pub edges: Vec<GraphEdge>,
}

impl GraphModel {
    /// Rebuilds graph topology from current process and TCP collector snapshots while keeping node positions.
    pub fn rebuild(
        &mut self,
        processes: &HashMap<ProcessIdentity, ProcessSnapshot>,
        connections: &HashMap<TcpConnectionIdentity, TcpConnection>,
    ) {
        self.rebuild_with_files(processes, connections, &[], &[]);
    }

    pub fn rebuild_with_files(
        &mut self,
        processes: &HashMap<ProcessIdentity, ProcessSnapshot>,
        connections: &HashMap<TcpConnectionIdentity, TcpConnection>,
        file_events: &[FileEvent],
        watched_folders: &[std::path::PathBuf],
    ) {
        let mut next = Self::default();
        let mut process_by_pid = HashMap::with_capacity(processes.len());
        let mut app_ids = HashMap::new();

        for process in processes.values() {
            process_by_pid.insert(process.identity.pid, process.identity);
            let app_path = process
                .executable_path
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned());
            let app_key = app_path
                .as_ref()
                .map(|path| path.to_lowercase())
                .unwrap_or_else(|| format!("name:{}", process.name.to_lowercase()));
            let app_id = GraphNodeId::Application(app_key.clone());
            let app_label = app_path
                .as_deref()
                .and_then(|path| std::path::Path::new(path).file_name())
                .map(|name| name.to_string_lossy().into_owned())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| process.name.clone());
            next.nodes
                .entry(app_id.clone())
                .or_insert_with(|| GraphNode {
                    id: app_id.clone(),
                    kind: GraphNodeKind::Application,
                    label: app_label,
                    details: app_path
                        .clone()
                        .unwrap_or_else(|| "Executable path unavailable".into()),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                });
            app_ids.insert(process.identity, app_id.clone());
            let process_id = GraphNodeId::Process(process.identity);
            next.nodes.insert(process_id.clone(), GraphNode {
                id: process_id.clone(), kind: GraphNodeKind::Process,
                label: format!("{} · {}", process.name, process.identity.pid),
                details: format!("PID: {}\nParent PID: {}\nStarted: {} (Unix seconds)\nCPU: {:.1}%\nMemory: {} bytes\nMetadata: {:?}", process.identity.pid, process.parent_pid.map_or_else(|| "unknown".into(), |pid| pid.to_string()), process.identity.start_time, process.cpu_usage_percent, process.memory_bytes, process.access),
                position: Vec2::ZERO, velocity: Vec2::ZERO, pinned: false,
            });
            next.edges.push(GraphEdge {
                from: process_id,
                to: app_id,
                kind: GraphEdgeKind::Runs,
            });
        }

        for process in processes.values() {
            if let Some(parent_pid) = process.parent_pid {
                if let Some(parent) = process_by_pid.get(&parent_pid) {
                    next.edges.push(GraphEdge {
                        from: GraphNodeId::Process(*parent),
                        to: GraphNodeId::Process(process.identity),
                        kind: GraphEdgeKind::ParentChild,
                    });
                }
            }
        }

        for connection in connections.values() {
            let id = &connection.identity;
            let local_id = GraphNodeId::Endpoint(EndpointNodeId {
                family: id.family,
                address: id.local_addr,
                scope_id: id.local_scope_id,
                port: id.local_port,
                role: EndpointRole::Local {
                    owning_pid: id.owning_pid,
                },
            });
            let local_label =
                format_endpoint(id.family, id.local_addr, id.local_scope_id, id.local_port);
            next.nodes
                .entry(local_id.clone())
                .or_insert_with(|| GraphNode {
                    id: local_id.clone(),
                    kind: GraphNodeKind::Endpoint,
                    label: local_label.clone(),
                    details: format!(
                        "Local endpoint · {}\nState: {}\nOwning PID: {}",
                        id.family.label(),
                        connection.state.label(),
                        id.owning_pid
                            .map_or_else(|| "unknown".into(), |pid| pid.to_string())
                    ),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                });
            if let Some(pid) = id.owning_pid {
                if let Some(process_identity) = process_by_pid.get(&pid) {
                    next.edges.push(GraphEdge {
                        from: GraphNodeId::Process(*process_identity),
                        to: local_id.clone(),
                        kind: GraphEdgeKind::OwnsEndpoint,
                    });
                }
            }

            let remote_unspecified = id.remote_port == 0 && id.remote_addr.is_unspecified();
            if !remote_unspecified {
                let remote_id = GraphNodeId::Endpoint(EndpointNodeId {
                    family: id.family,
                    address: id.remote_addr,
                    scope_id: id.remote_scope_id,
                    port: id.remote_port,
                    role: EndpointRole::Remote,
                });
                let remote_label = format_endpoint(
                    id.family,
                    id.remote_addr,
                    id.remote_scope_id,
                    id.remote_port,
                );
                next.nodes
                    .entry(remote_id.clone())
                    .or_insert_with(|| GraphNode {
                        id: remote_id.clone(),
                        kind: GraphNodeKind::Endpoint,
                        label: remote_label,
                        details: format!(
                            "Remote endpoint · {}\nObserved TCP state: {}",
                            id.family.label(),
                            connection.state.label()
                        ),
                        position: Vec2::ZERO,
                        velocity: Vec2::ZERO,
                        pinned: false,
                    });
                next.edges.push(GraphEdge {
                    from: local_id,
                    to: remote_id,
                    kind: GraphEdgeKind::ObservedTcp(connection.state),
                });
            }
        }

        for folder in watched_folders {
            let id = GraphNodeId::Folder(folder.clone());
            next.nodes.insert(
                id.clone(),
                GraphNode {
                    id,
                    kind: GraphNodeKind::Folder,
                    label: folder
                        .file_name()
                        .unwrap_or(folder.as_os_str())
                        .to_string_lossy()
                        .into_owned(),
                    details: folder.display().to_string(),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                },
            );
        }
        for event in file_events.iter().rev().take(500) {
            let FileEvent::Activity {
                folder,
                kind,
                path,
                old_path,
                ..
            } = event
            else {
                continue;
            };
            let id = GraphNodeId::File(path.clone());
            next.nodes.entry(id.clone()).or_insert_with(|| GraphNode {
                id: id.clone(),
                kind: GraphNodeKind::File,
                label: path
                    .file_name()
                    .unwrap_or(path.as_os_str())
                    .to_string_lossy()
                    .into_owned(),
                details: format!(
                    "{} · {}",
                    match kind {
                        FileActivityKind::Created => "Created",
                        FileActivityKind::Modified => "Modified",
                        FileActivityKind::Deleted => "Deleted",
                        FileActivityKind::Renamed => "Renamed",
                    },
                    path.display()
                ),
                position: Vec2::ZERO,
                velocity: Vec2::ZERO,
                pinned: false,
            });
            let folder_id = GraphNodeId::Folder(folder.clone());
            next.nodes
                .entry(folder_id.clone())
                .or_insert_with(|| GraphNode {
                    id: folder_id.clone(),
                    kind: GraphNodeKind::Folder,
                    label: folder
                        .file_name()
                        .unwrap_or(folder.as_os_str())
                        .to_string_lossy()
                        .into_owned(),
                    details: folder.display().to_string(),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                });
            next.edges.push(GraphEdge {
                from: folder_id,
                to: id,
                kind: GraphEdgeKind::Contains,
            });
            if let Some(old_path) = old_path {
                let old_id = GraphNodeId::File(old_path.clone());
                next.nodes
                    .entry(old_id.clone())
                    .or_insert_with(|| GraphNode {
                        id: old_id,
                        kind: GraphNodeKind::File,
                        label: old_path
                            .file_name()
                            .unwrap_or(old_path.as_os_str())
                            .to_string_lossy()
                            .into_owned(),
                        details: format!("Renamed from {}", old_path.display()),
                        position: Vec2::ZERO,
                        velocity: Vec2::ZERO,
                        pinned: false,
                    });
            }
        }

        let mut unique_edges = HashSet::new();
        next.edges.retain(|edge| unique_edges.insert(edge.clone()));
        for (id, node) in &mut next.nodes {
            if let Some(old) = self.nodes.get(id) {
                node.position = old.position;
                node.velocity = old.velocity;
                node.pinned = old.pinned;
            } else {
                node.position = initial_position(id, node.kind);
            }
        }
        *self = next;
    }

    /// Builds an overview graph by grouping processes into applications and TCP endpoints by remote host.
    pub fn rebuild_simplified(
        &mut self,
        processes: &HashMap<ProcessIdentity, ProcessSnapshot>,
        connections: &HashMap<TcpConnectionIdentity, TcpConnection>,
        file_events: &[FileEvent],
        watched_folders: &[std::path::PathBuf],
    ) {
        let mut next = Self::default();
        let app_id_for_pid: HashMap<u32, GraphNodeId> = processes
            .values()
            .map(|process| {
                let key = process
                    .executable_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().to_lowercase())
                    .unwrap_or_else(|| format!("name:{}", process.name.to_lowercase()));
                (process.identity.pid, GraphNodeId::Application(key))
            })
            .collect();
        let mut app_stats: HashMap<GraphNodeId, (usize, f32, u64, String)> = HashMap::new();
        for process in processes.values() {
            let id = app_id_for_pid[&process.identity.pid].clone();
            let entry = app_stats.entry(id).or_insert((
                0,
                0.0,
                0,
                process
                    .executable_path
                    .as_ref()
                    .map_or_else(|| process.name.clone(), |p| p.display().to_string()),
            ));
            entry.0 += 1;
            entry.1 += process.cpu_usage_percent;
            entry.2 = entry.2.saturating_add(process.memory_bytes);
        }
        for (id, (count, cpu, memory, path)) in app_stats {
            let label = std::path::Path::new(&path)
                .file_name()
                .map_or(path.clone(), |n| n.to_string_lossy().into_owned());
            next.nodes.insert(id.clone(), GraphNode { id, kind: GraphNodeKind::Application, label: format!("{label} · {count}"), details: format!("Application group\nExecutable: {path}\nProcesses: {count}\nCombined CPU: {cpu:.1}%\nCombined memory: {memory} bytes"), position: Vec2::ZERO, velocity: Vec2::ZERO, pinned: false });
        }
        let mut host_ports: HashMap<std::net::IpAddr, HashSet<u16>> = HashMap::new();
        let mut app_hosts: HashSet<(GraphNodeId, std::net::IpAddr)> = HashSet::new();
        for connection in connections.values() {
            let identity = &connection.identity;
            if identity.remote_port == 0 && identity.remote_addr.is_unspecified() {
                continue;
            }
            host_ports
                .entry(identity.remote_addr)
                .or_default()
                .insert(identity.remote_port);
            if let Some(app) = identity.owning_pid.and_then(|pid| app_id_for_pid.get(&pid)) {
                app_hosts.insert((app.clone(), identity.remote_addr));
            }
        }
        for (address, ports) in &host_ports {
            let id = GraphNodeId::Host(*address);
            let mut ports: Vec<_> = ports.iter().copied().collect();
            ports.sort_unstable();
            next.nodes.insert(
                id.clone(),
                GraphNode {
                    id,
                    kind: GraphNodeKind::Host,
                    label: address.to_string(),
                    details: format!(
                        "Remote host\nAddress: {address}\nObserved TCP ports: {}",
                        ports
                            .iter()
                            .map(u16::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                },
            );
        }
        for (app, address) in app_hosts {
            next.edges.push(GraphEdge {
                from: app,
                to: GraphNodeId::Host(address),
                kind: GraphEdgeKind::ConnectsTo,
            });
        }
        for folder in watched_folders {
            let id = GraphNodeId::Folder(folder.clone());
            next.nodes.insert(
                id.clone(),
                GraphNode {
                    id,
                    kind: GraphNodeKind::Folder,
                    label: folder
                        .file_name()
                        .unwrap_or(folder.as_os_str())
                        .to_string_lossy()
                        .into_owned(),
                    details: folder.display().to_string(),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                },
            );
        }
        for event in file_events.iter().rev().take(100) {
            if let FileEvent::Activity {
                folder, kind, path, ..
            } = event
            {
                let id = GraphNodeId::File(path.clone());
                next.nodes.entry(id.clone()).or_insert_with(|| GraphNode {
                    id: id.clone(),
                    kind: GraphNodeKind::File,
                    label: path
                        .file_name()
                        .unwrap_or(path.as_os_str())
                        .to_string_lossy()
                        .into_owned(),
                    details: format!("{kind:?} · {}", path.display()),
                    position: Vec2::ZERO,
                    velocity: Vec2::ZERO,
                    pinned: false,
                });
                let folder_id = GraphNodeId::Folder(folder.clone());
                next.nodes
                    .entry(folder_id.clone())
                    .or_insert_with(|| GraphNode {
                        id: folder_id.clone(),
                        kind: GraphNodeKind::Folder,
                        label: folder
                            .file_name()
                            .unwrap_or(folder.as_os_str())
                            .to_string_lossy()
                            .into_owned(),
                        details: folder.display().to_string(),
                        position: Vec2::ZERO,
                        velocity: Vec2::ZERO,
                        pinned: false,
                    });
                next.edges.push(GraphEdge {
                    from: folder_id,
                    to: id,
                    kind: GraphEdgeKind::Contains,
                });
            }
        }
        let mut unique_edges = HashSet::new();
        next.edges.retain(|edge| unique_edges.insert(edge.clone()));
        for (id, node) in &mut next.nodes {
            if let Some(old) = self.nodes.get(id) {
                node.position = old.position;
                node.velocity = old.velocity;
                node.pinned = old.pinned;
            } else {
                node.position = initial_position(id, node.kind);
            }
        }
        *self = next;
    }

    pub fn set_position(&mut self, id: &GraphNodeId, position: Vec2) {
        if let Some(node) = self.nodes.get_mut(id) {
            node.position = position;
            node.velocity = Vec2::ZERO;
        }
    }

    pub fn set_pinned(&mut self, id: &GraphNodeId, pinned: bool) {
        if let Some(node) = self.nodes.get_mut(id) {
            node.pinned = pinned;
            if !pinned {
                node.velocity = Vec2::ZERO;
            }
        }
    }
}

fn format_endpoint(family: TcpFamily, address: std::net::IpAddr, scope: u32, port: u16) -> String {
    match (family, address) {
        (TcpFamily::Ipv6, std::net::IpAddr::V6(address)) if scope != 0 => {
            format!("[{address}%{scope}]:{port}")
        }
        (_, std::net::IpAddr::V6(address)) => format!("[{address}]:{port}"),
        (_, address) => format!("{address}:{port}"),
    }
}

fn initial_position(id: &GraphNodeId, kind: GraphNodeKind) -> Vec2 {
    let seed = format!("{id:?}").bytes().fold(0x811c9dc5u32, |hash, byte| {
        hash.wrapping_mul(0x01000193) ^ u32::from(byte)
    });
    let angle = (seed as f32 / u32::MAX as f32) * std::f32::consts::TAU;
    let base = match kind {
        GraphNodeKind::Application => 75.0,
        GraphNodeKind::Process => 175.0,
        GraphNodeKind::Endpoint => 300.0,
        GraphNodeKind::Folder => 45.0,
        GraphNodeKind::File => 100.0,
        GraphNodeKind::Host => 260.0,
    };
    let radius = base + ((seed >> 12) % 70) as f32;
    Vec2::new(angle.cos() * radius, angle.sin() * radius)
}

/// Force-directed layout parameters. No rendering framework types are used here.
#[derive(Debug, Clone, Copy)]
pub struct ForceLayout {
    pub repulsion_radius: f32,
    pub charge: f32,
    pub spring_strength: f32,
    pub spring_length: f32,
    pub gravity: f32,
    pub damping: f32,
}

impl Default for ForceLayout {
    fn default() -> Self {
        Self {
            repulsion_radius: 210.0,
            charge: 9000.0,
            spring_strength: 0.035,
            spring_length: 130.0,
            gravity: 0.0013,
            damping: 0.84,
        }
    }
}

impl ForceLayout {
    /// Advances one bounded simulation step using spatial buckets for local repulsion.
    pub fn step(&self, graph: &mut GraphModel, delta_seconds: f32) {
        if graph.nodes.len() < 2 {
            return;
        }
        let dt = delta_seconds.clamp(0.001, 0.04);
        let ids: Vec<_> = graph.nodes.keys().cloned().collect();
        let positions: Vec<_> = ids.iter().map(|id| graph.nodes[id].position).collect();
        let mut forces = vec![Vec2::ZERO; ids.len()];
        let mut buckets: HashMap<(i32, i32), Vec<usize>> = HashMap::new();
        let cell_size = self.repulsion_radius.max(1.0);
        for (index, position) in positions.iter().enumerate() {
            let cell = (
                (position.x / cell_size).floor() as i32,
                (position.y / cell_size).floor() as i32,
            );
            buckets.entry(cell).or_default().push(index);
        }
        let radius_sq = self.repulsion_radius * self.repulsion_radius;
        for (index, position) in positions.iter().enumerate() {
            let cell = (
                (position.x / cell_size).floor() as i32,
                (position.y / cell_size).floor() as i32,
            );
            for x in cell.0 - 1..=cell.0 + 1 {
                for y in cell.1 - 1..=cell.1 + 1 {
                    if let Some(neighbors) = buckets.get(&(x, y)) {
                        for other in neighbors.iter().copied().filter(|other| *other != index) {
                            let mut delta = *position - positions[other];
                            let distance_sq = delta.x * delta.x + delta.y * delta.y;
                            if distance_sq < radius_sq {
                                if distance_sq < 0.01 {
                                    delta = Vec2::new(if index < other { -1.0 } else { 1.0 }, 0.5);
                                }
                                let distance_sq = distance_sq.max(100.0);
                                forces[index] += delta.normalized() * (self.charge / distance_sq);
                            }
                        }
                    }
                }
            }
        }
        let indices: HashMap<_, _> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        for edge in &graph.edges {
            let (Some(a), Some(b)) = (indices.get(&edge.from), indices.get(&edge.to)) else {
                continue;
            };
            let (a, b) = (*a, *b);
            let delta = positions[b] - positions[a];
            let distance = delta.length().max(0.001);
            let ideal = match edge.kind {
                GraphEdgeKind::ParentChild => self.spring_length * 1.2,
                GraphEdgeKind::ObservedTcp(_) => self.spring_length * 1.5,
                _ => self.spring_length,
            };
            let force = delta * (((distance - ideal) * self.spring_strength) / distance);
            forces[a] += force;
            forces[b] -= force;
        }
        for (index, id) in ids.iter().enumerate() {
            let Some(node) = graph.nodes.get_mut(id) else {
                continue;
            };
            if node.pinned {
                node.velocity = Vec2::ZERO;
                continue;
            }
            forces[index] += node.position * -self.gravity;
            node.velocity += forces[index] * dt;
            node.velocity *= self.damping.powf(dt * 60.0);
            let speed = node.velocity.length();
            if speed > 720.0 {
                node.velocity *= 720.0 / speed;
            }
            node.position += node.velocity * dt;
            if !node.position.x.is_finite() || !node.position.y.is_finite() {
                node.position = initial_position(id, node.kind);
                node.velocity = Vec2::ZERO;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use afterimage_core::{ProcessAccess, TcpConnectionIdentity};
    use std::{
        net::{IpAddr, Ipv4Addr},
        path::PathBuf,
    };

    fn process(pid: u32, parent_pid: Option<u32>, path: &str) -> ProcessSnapshot {
        ProcessSnapshot {
            identity: ProcessIdentity {
                pid,
                start_time: 1000 + u64::from(pid),
            },
            parent_pid,
            name: format!("worker{pid}"),
            executable_path: Some(PathBuf::from(path)),
            cpu_usage_percent: 1.0,
            memory_bytes: 4096,
            access: ProcessAccess::Complete,
        }
    }

    fn tcp(pid: u32) -> TcpConnection {
        TcpConnection {
            identity: TcpConnectionIdentity {
                family: TcpFamily::Ipv4,
                local_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
                local_scope_id: 0,
                local_port: 51000,
                remote_addr: IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
                remote_scope_id: 0,
                remote_port: 443,
                owning_pid: Some(pid),
            },
            state: TcpState::Established,
        }
    }

    #[test]
    fn builds_application_process_hierarchy_and_tcp_endpoint_relations() {
        let parent = process(10, None, r"C:\Apps\tool.exe");
        let child = process(11, Some(10), r"C:\Apps\tool.exe");
        let processes = [(parent.identity, parent), (child.identity, child)].into();
        let connections = [(tcp(11).identity.clone(), tcp(11))].into();
        let mut graph = GraphModel::default();
        graph.rebuild(&processes, &connections);
        assert_eq!(
            graph
                .nodes
                .values()
                .filter(|node| node.kind == GraphNodeKind::Application)
                .count(),
            1
        );
        assert_eq!(
            graph
                .nodes
                .values()
                .filter(|node| node.kind == GraphNodeKind::Process)
                .count(),
            2
        );
        assert!(graph
            .edges
            .iter()
            .any(|edge| edge.kind == GraphEdgeKind::ParentChild));
        assert!(graph
            .edges
            .iter()
            .any(|edge| edge.kind == GraphEdgeKind::Runs));
        assert!(graph
            .edges
            .iter()
            .any(|edge| edge.kind == GraphEdgeKind::ObservedTcp(TcpState::Established)));
        assert!(
            graph
                .nodes
                .values()
                .filter(|node| node.kind == GraphNodeKind::Endpoint)
                .count()
                >= 2
        );
    }

    #[test]
    fn file_activity_adds_folder_file_and_contains_edge() {
        use afterimage_core::{FileActivityKind, FileEvent};
        let folder = PathBuf::from(r"C:\watched");
        let file = folder.join("note.txt");
        let event = FileEvent::Activity {
            observed_at_ms: 10,
            folder: folder.clone(),
            kind: FileActivityKind::Created,
            path: file.clone(),
            old_path: None,
            is_directory: Some(false),
        };
        let mut graph = GraphModel::default();
        graph.rebuild_with_files(
            &HashMap::new(),
            &HashMap::new(),
            &[event],
            &[folder.clone()],
        );
        assert!(graph.nodes.contains_key(&GraphNodeId::Folder(folder)));
        assert!(graph.nodes.contains_key(&GraphNodeId::File(file.clone())));
        assert!(graph
            .edges
            .iter()
            .any(|edge| edge.kind == GraphEdgeKind::Contains
                && edge.to == GraphNodeId::File(file.clone())));
    }

    #[test]
    fn simplified_view_groups_processes_and_endpoints_by_application_and_host() {
        let parent = process(10, None, r"C:\Apps\tool.exe");
        let child = process(11, Some(10), r"C:\Apps\tool.exe");
        let other = process(12, None, r"C:\Apps\other.exe");
        let processes: HashMap<_, _> = [parent, child, other]
            .into_iter()
            .map(|p| (p.identity, p))
            .collect();
        let first = tcp(11);
        let mut second = tcp(10);
        second.identity.remote_port = 8443;
        let other_app = tcp(12);
        let connections: HashMap<_, _> = [first, second, other_app]
            .into_iter()
            .map(|c| (c.identity.clone(), c))
            .collect();
        let mut graph = GraphModel::default();
        graph.rebuild_simplified(&processes, &connections, &[], &[]);
        assert_eq!(
            graph
                .nodes
                .values()
                .filter(|n| n.kind == GraphNodeKind::Application)
                .count(),
            2
        );
        assert_eq!(
            graph
                .nodes
                .values()
                .filter(|n| n.kind == GraphNodeKind::Host)
                .count(),
            1
        );
        assert!(!graph
            .nodes
            .values()
            .any(|n| n.kind == GraphNodeKind::Process || n.kind == GraphNodeKind::Endpoint));
        assert_eq!(
            graph
                .edges
                .iter()
                .filter(|e| e.kind == GraphEdgeKind::ConnectsTo)
                .count(),
            2
        );
        let host = graph
            .nodes
            .values()
            .find(|n| n.kind == GraphNodeKind::Host)
            .unwrap();
        assert!(host.details.contains("443, 8443"));
    }

    #[test]
    fn layout_is_finite_and_respects_drag_pins() {
        let p = process(10, None, r"C:\Apps\tool.exe");
        let processes = [(p.identity, p)].into();
        let mut graph = GraphModel::default();
        graph.rebuild(&processes, &HashMap::new());
        let id = GraphNodeId::Process(ProcessIdentity {
            pid: 10,
            start_time: 1010,
        });
        graph.set_position(&id, Vec2::new(42.0, -18.0));
        graph.set_pinned(&id, true);
        let before = graph.nodes[&id].position;
        ForceLayout::default().step(&mut graph, 1.0 / 60.0);
        assert_eq!(graph.nodes[&id].position, before);
        assert!(graph
            .nodes
            .values()
            .all(|node| node.position.x.is_finite() && node.position.y.is_finite()));
    }

    #[test]
    fn rebuild_preserves_positions_for_existing_nodes() {
        let p = process(10, None, r"C:\Apps\tool.exe");
        let processes = [(p.identity, p)].into();
        let mut graph = GraphModel::default();
        graph.rebuild(&processes, &HashMap::new());
        let id = GraphNodeId::Process(ProcessIdentity {
            pid: 10,
            start_time: 1010,
        });
        graph.set_position(&id, Vec2::new(-70.0, 25.0));
        graph.rebuild(&processes, &HashMap::new());
        assert_eq!(graph.nodes[&id].position, Vec2::new(-70.0, 25.0));
    }
}
