import { Database, Row } from '../storage/table';
import { WAL } from '../wal/log';
import { WALRecord, WALRecordType } from '../wal/record';
import { TransactionManager } from '../wal/transaction';

export enum NodeRole {
  LEADER = 'LEADER',
  FOLLOWER = 'FOLLOWER',
  CANDIDATE = 'CANDIDATE',
}

export enum NodeState {
  ONLINE = 'ONLINE',
  OFFLINE = 'OFFLINE',
  RECOVERING = 'RECOVERING',
  SYNCING = 'SYNCING',
}

export interface Operation {
  type: 'INSERT' | 'UPDATE' | 'DELETE';
  table: string;
  row?: Record<string, any>;
  id?: string;
  changes?: Record<string, any>;
}

export interface ExecuteResult {
  success: boolean;
  result?: any;
  lsn?: number;
  error?: string;
}

export class ReplicaNode {
  public id: string;
  public name: string;
  public role: NodeRole;
  public state: NodeState;
  public database: Database;
  public wal: WAL;
  public txManager: TransactionManager;
  public appliedLSN: number = 0;
  public leader: ReplicaNode | null = null;
  public followers: ReplicaNode[] = [];
  private createdAt: number = Date.now();
  private opsCount: number = 0;

  constructor(id: string, name: string, role: NodeRole = NodeRole.FOLLOWER) {
    this.id = id;
    this.name = name;
    this.role = role;
    this.state = NodeState.ONLINE;
    this.database = new Database();
    this.wal = new WAL();
    this.txManager = new TransactionManager(this.wal);
  }

  execute(op: Operation): ExecuteResult {
    if (this.state !== NodeState.ONLINE) {
      return { success: false, error: 'Node ' + this.name + ' is ' + this.state };
    }
    if (this.role !== NodeRole.LEADER) {
      return { success: false, error: 'Node ' + this.name + ' is not leader (role: ' + this.role + ')' };
    }

    const table = this.database.getTable(op.table);
    if (!table) return { success: false, error: 'Table ' + op.table + ' not found' };

    let result: any;
    let record: WALRecord;

    try {
      switch (op.type) {
        case 'INSERT': {
          const id = table.insert(op.row ?? {});
          const inserted = table.get(id);
          record = this.wal.append({
            type: WALRecordType.INSERT, tableName: op.table, rowId: id,
            before: null, after: inserted,
          });
          result = inserted;
          break;
        }
        case 'UPDATE': {
          if (!op.id) return { success: false, error: 'Update requires id' };
          const before = table.get(op.id);
          if (!before) return { success: false, error: 'Row ' + op.id + ' not found' };
          const updated = table.update(op.id, op.changes ?? {});
          record = this.wal.append({
            type: WALRecordType.UPDATE, tableName: op.table, rowId: op.id,
            before: { ...before }, after: updated,
          });
          result = updated;
          break;
        }
        case 'DELETE': {
          if (!op.id) return { success: false, error: 'Delete requires id' };
          const beforeDel = table.get(op.id);
          if (!beforeDel) return { success: false, error: 'Row ' + op.id + ' not found' };
          table.delete(op.id);
          record = this.wal.append({
            type: WALRecordType.DELETE, tableName: op.table, rowId: op.id,
            before: beforeDel, after: null,
          });
          result = { deleted: op.id };
          break;
        }
        default:
          return { success: false, error: 'Unknown operation type' };
      }

      this.appliedLSN = record!.lsn;
      this.opsCount++;
      this.wal.flush();
      this.replicateToFollowers();
      return { success: true, result, lsn: record!.lsn };
    } catch (e: any) {
      return { success: false, error: e.message };
    }
  }

  query(tableName: string, predicate?: (row: Row) => boolean): Row[] {
    if (this.state === NodeState.OFFLINE) return [];
    const table = this.database.getTable(tableName);
    if (!table) return [];
    return table.scan(predicate);
  }

  replicateToFollowers(): void {
    for (const follower of this.followers) {
      if (follower.state === NodeState.OFFLINE) continue;
      try {
        const records = this.wal.getRecordsAfter(follower.appliedLSN);
        for (const rec of records) {
          follower.applyWALRecord(rec);
        }
      } catch (_) { /* unreachable */ }
    }
  }

  applyWALRecord(record: WALRecord): void {
    const controlTypes: WALRecordType[] = [WALRecordType.CHECKPOINT, WALRecordType.BEGIN_TX, WALRecordType.COMMIT_TX, WALRecordType.ABORT_TX];
    if (controlTypes.includes(record.type)) {
      this.wal.append({ type: record.type, txId: record.txId });
      this.appliedLSN = Math.max(this.appliedLSN, record.lsn);
      return;
    }

    const tableName = record.tableName;
    if (!tableName) return;

    let table = this.database.getTable(tableName);
    if (!table) table = this.database.createTable(tableName, []);

    switch (record.type) {
      case WALRecordType.INSERT:
        if (record.after) table.insert(record.after);
        break;
      case WALRecordType.UPDATE:
        if (record.rowId && record.after) {
          const { _id, ...changes } = record.after;
          table.update(record.rowId, changes);
        }
        break;
      case WALRecordType.DELETE:
        if (record.rowId) table.delete(record.rowId);
        break;
    }

    this.wal.append({
      type: record.type, tableName: record.tableName,
      rowId: record.rowId, before: record.before, after: record.after,
    });
    this.appliedLSN = Math.max(this.appliedLSN, record.lsn);
  }

  streamFrom(leaderNode: ReplicaNode, fromLSN: number): number {
    const records = leaderNode.wal.getRecordsAfter(fromLSN);
    for (const rec of records) this.applyWALRecord(rec);
    return records.length;
  }

  fullSync(leaderNode: ReplicaNode): void {
    this.state = NodeState.SYNCING;
    const snapshot = leaderNode.database.snapshot(leaderNode.appliedLSN);
    this.database.restoreFromSnapshot(snapshot);
    this.appliedLSN = snapshot.lsn;
    this.state = NodeState.ONLINE;
  }

  incrementalSync(leaderNode: ReplicaNode): number {
    this.state = NodeState.SYNCING;
    const count = this.streamFrom(leaderNode, this.appliedLSN);
    this.state = NodeState.ONLINE;
    return count;
  }

  getReplicationLag(): number {
    if (!this.leader) return 0;
    return this.leader.appliedLSN - this.appliedLSN;
  }

  goOffline(): void { this.state = NodeState.OFFLINE; }
  goOnline(): void { this.state = NodeState.ONLINE; }
  promoteToLeader(): void { this.role = NodeRole.LEADER; this.leader = null; }
  demoteToFollower(): void { this.role = NodeRole.FOLLOWER; this.followers = []; }

  getStats(): Record<string, any> {
    return {
      id: this.id, name: this.name, role: this.role, state: this.state,
      appliedLSN: this.appliedLSN, walSize: this.wal.size(),
      replicationLag: this.getReplicationLag(), opsCount: this.opsCount,
      uptime: Date.now() - this.createdAt, tables: this.database.listTables(),
    };
  }
}
