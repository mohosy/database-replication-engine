// Cluster Manager — leader election, failover, split-brain

import { ReplicaNode, NodeRole, NodeState } from '../replica/node';

export interface ClusterConfig {
  replicationFactor: number;
  syncMode: 'sync' | 'async' | 'semi-sync';
  electionTimeout: number;
  heartbeatInterval: number;
}

const DEFAULT_CONFIG: ClusterConfig = {
  replicationFactor: 3,
  syncMode: 'sync',
  electionTimeout: 5000,
  heartbeatInterval: 1000,
};

export class ClusterManager {
  public nodes: Map<string, ReplicaNode> = new Map();
  public leader: ReplicaNode | null = null;
  public config: ClusterConfig;
  private nextNodeId: number = 0;

  constructor(config: Partial<ClusterConfig> = {}) {
    this.config = { ...DEFAULT_CONFIG, ...config };
  }

  addNode(name: string): ReplicaNode {
    const id = `node_${++this.nextNodeId}`;
    const role = this.leader ? NodeRole.FOLLOWER : NodeRole.LEADER;
    const node = new ReplicaNode(id, name, role);

    if (!this.leader) {
      this.leader = node;
    } else {
      // Wire up leader-follower
      node.leader = this.leader;
      node.role = NodeRole.FOLLOWER;
      this.leader.followers.push(node);
      // Sync from leader
      node.fullSync(this.leader);
    }

    this.nodes.set(id, node);
    return node;
  }

  removeNode(id: string): boolean {
    const node = this.nodes.get(id);
    if (!node) return false;

    if (node === this.leader) {
      this.leader.followers.forEach(f => { f.leader = null; });
      this.leader = null;
      this.nodes.delete(id);
      // Elect new leader if there are remaining nodes
      if (this.nodes.size > 0) {
        this.electLeader();
      }
    } else {
      // Remove from leader's followers
      if (this.leader) {
        this.leader.followers = this.leader.followers.filter(f => f.id !== id);
      }
      this.nodes.delete(id);
    }
    return true;
  }

  electLeader(): ReplicaNode {
    const candidates = [...this.nodes.values()].filter(
      n => n.state === NodeState.ONLINE || n.state === NodeState.SYNCING
    );

    if (candidates.length === 0) {
      throw new Error('No available nodes for leader election');
    }

    // Highest LSN wins; tie-break by ID (lexicographic)
    candidates.sort((a, b) => {
      if (b.appliedLSN !== a.appliedLSN) return b.appliedLSN - a.appliedLSN;
      return a.id < b.id ? -1 : 1;
    });

    const newLeader = candidates[0];

    // Demote old leader if exists
    if (this.leader && this.leader.id !== newLeader.id) {
      this.leader.demoteToFollower();
    }

    // Promote new leader
    newLeader.promoteToLeader();
    this.leader = newLeader;

    // Reassign followers
    newLeader.followers = [];
    for (const [, node] of this.nodes) {
      if (node.id !== newLeader.id) {
        node.role = NodeRole.FOLLOWER;
        node.leader = newLeader;
        newLeader.followers.push(node);
      }
    }

    return newLeader;
  }

  failover(): ReplicaNode {
    if (this.leader) {
      this.leader.goOffline();
    }
    const newLeader = this.electLeader();

    // Resync followers that are behind
    for (const follower of newLeader.followers) {
      if (follower.state === NodeState.ONLINE && follower.appliedLSN < newLeader.appliedLSN) {
        follower.incrementalSync(newLeader);
      }
    }

    return newLeader;
  }

  detectSplitBrain(): boolean {
    const leaders = [...this.nodes.values()].filter(n => n.role === NodeRole.LEADER);
    return leaders.length > 1;
  }

  healSplitBrain(): void {
    const leaders = [...this.nodes.values()].filter(n => n.role === NodeRole.LEADER);
    if (leaders.length <= 1) return;

    // Keep leader with highest LSN
    leaders.sort((a, b) => {
      if (b.appliedLSN !== a.appliedLSN) return b.appliedLSN - a.appliedLSN;
      return a.id < b.id ? -1 : 1;
    });

    const trueLeader = leaders[0];
    for (let i = 1; i < leaders.length; i++) {
      leaders[i].demoteToFollower();
      leaders[i].leader = trueLeader;
      trueLeader.followers.push(leaders[i]);
      if (leaders[i].state === NodeState.ONLINE) {
        leaders[i].incrementalSync(trueLeader);
      }
    }
    this.leader = trueLeader;
  }

  getClusterStatus(): object {
    const nodeStatuses = [...this.nodes.values()].map(n => ({
      id: n.id,
      name: n.name,
      role: n.role,
      state: n.state,
      appliedLSN: n.appliedLSN,
      replicationLag: n.getReplicationLag(),
      tables: n.database.listTables(),
    }));

    return {
      leader: this.leader ? { id: this.leader.id, name: this.leader.name } : null,
      nodeCount: this.nodes.size,
      config: this.config,
      nodes: nodeStatuses,
      splitBrain: this.detectSplitBrain(),
    };
  }

  simulatePartition(nodeIds: string[]): void {
    for (const id of nodeIds) {
      const node = this.nodes.get(id);
      if (node) {
        node.goOffline();
        // Remove from leader's follower list
        if (this.leader && node !== this.leader) {
          this.leader.followers = this.leader.followers.filter(f => f.id !== id);
        }
      }
    }
  }

  healPartition(): void {
    for (const [, node] of this.nodes) {
      if (node.state === NodeState.OFFLINE) {
        node.goOnline();
        if (this.leader && node !== this.leader) {
          node.leader = this.leader;
          node.role = NodeRole.FOLLOWER;
          if (!this.leader.followers.includes(node)) {
            this.leader.followers.push(node);
          }
          node.incrementalSync(this.leader);
        }
      }
    }
  }

  getTopologyAscii(): string {
    if (!this.leader) return '  (no cluster)';
    const lines: string[] = [];
    lines.push(`  [${this.leader.name}] (LEADER, LSN=${this.leader.appliedLSN}, ${this.leader.state})`);
    for (const f of this.leader.followers) {
      const lag = f.getReplicationLag();
      lines.push(`    +-- [${f.name}] (FOLLOWER, LSN=${f.appliedLSN}, lag=${lag}, ${f.state})`);
    }
    return lines.join('\n');
  }
}
