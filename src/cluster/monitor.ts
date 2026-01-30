// Cluster health monitoring

import { ReplicaNode, NodeState, NodeRole } from '../replica/node';
import { ClusterManager } from './manager';

export enum HealthStatus {
  HEALTHY = 'HEALTHY',
  DEGRADED = 'DEGRADED',
  CRITICAL = 'CRITICAL',
  UNKNOWN = 'UNKNOWN',
}

export interface NodeHealth {
  nodeId: string;
  status: HealthStatus;
  lastHeartbeat: number;
  replicationLag: number;
  opsPerSecond: number;
  uptime: number;
}

export class ClusterMonitor {
  checkNode(node: ReplicaNode): NodeHealth {
    const stats = node.getStats() as any;
    let status: HealthStatus;

    if (node.state === NodeState.OFFLINE) {
      status = HealthStatus.CRITICAL;
    } else if (node.state === NodeState.SYNCING || node.state === NodeState.RECOVERING) {
      status = HealthStatus.DEGRADED;
    } else if (node.getReplicationLag() > 10) {
      status = HealthStatus.DEGRADED;
    } else {
      status = HealthStatus.HEALTHY;
    }

    const uptimeMs = stats.uptime || 1;
    return {
      nodeId: node.id,
      status,
      lastHeartbeat: Date.now(),
      replicationLag: node.getReplicationLag(),
      opsPerSecond: Math.round((stats.opsCount / (uptimeMs / 1000)) * 100) / 100,
      uptime: uptimeMs,
    };
  }

  checkCluster(manager: ClusterManager): { overall: HealthStatus; nodes: NodeHealth[] } {
    const nodes = [...manager.nodes.values()].map(n => this.checkNode(n));
    const criticalCount = nodes.filter(n => n.status === HealthStatus.CRITICAL).length;
    const degradedCount = nodes.filter(n => n.status === HealthStatus.DEGRADED).length;

    let overall: HealthStatus;
    if (criticalCount > 0 || !manager.leader || manager.leader.state !== NodeState.ONLINE) {
      overall = HealthStatus.CRITICAL;
    } else if (degradedCount > 0 || manager.detectSplitBrain()) {
      overall = HealthStatus.DEGRADED;
    } else if (nodes.length === 0) {
      overall = HealthStatus.UNKNOWN;
    } else {
      overall = HealthStatus.HEALTHY;
    }

    return { overall, nodes };
  }

  getAlerts(manager: ClusterManager): string[] {
    const alerts: string[] = [];

    if (!manager.leader) {
      alerts.push('CRITICAL: No leader node');
    } else if (manager.leader.state !== NodeState.ONLINE) {
      alerts.push(`CRITICAL: Leader ${manager.leader.name} is ${manager.leader.state}`);
    }

    if (manager.detectSplitBrain()) {
      alerts.push('CRITICAL: Split-brain detected — multiple leaders');
    }

    for (const [, node] of manager.nodes) {
      if (node.state === NodeState.OFFLINE) {
        alerts.push(`WARNING: Node ${node.name} is offline`);
      }
      const lag = node.getReplicationLag();
      if (lag > 5) {
        alerts.push(`WARNING: Node ${node.name} replication lag = ${lag}`);
      }
    }

    const onlineCount = [...manager.nodes.values()].filter(n => n.state === NodeState.ONLINE).length;
    if (onlineCount < manager.config.replicationFactor) {
      alerts.push(`WARNING: Only ${onlineCount}/${manager.config.replicationFactor} nodes online`);
    }

    return alerts;
  }
}
