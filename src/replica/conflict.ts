import { WALRecord } from '../wal/record';

export enum ConflictType {
  WRITE_WRITE = 'WRITE_WRITE',
  DELETE_UPDATE = 'DELETE_UPDATE',
  SCHEMA_CONFLICT = 'SCHEMA_CONFLICT',
}

export enum ConflictResolution {
  LAST_WRITER_WINS = 'LAST_WRITER_WINS',
  FIRST_WRITER_WINS = 'FIRST_WRITER_WINS',
  MERGE = 'MERGE',
  REJECT = 'REJECT',
}

export interface Conflict {
  type: ConflictType;
  table: string;
  rowId: string;
  localRecord: WALRecord;
  remoteRecord: WALRecord;
  resolvedBy: ConflictResolution;
  resolution: WALRecord;
}

export class ConflictResolver {
  public strategy: ConflictResolution;
  public history: Conflict[] = [];

  constructor(strategy: ConflictResolution = ConflictResolution.LAST_WRITER_WINS) {
    this.strategy = strategy;
  }

  resolve(local: WALRecord, remote: WALRecord): WALRecord {
    switch (this.strategy) {
      case ConflictResolution.LAST_WRITER_WINS:
        return local.timestamp >= remote.timestamp ? local : remote;
      case ConflictResolution.FIRST_WRITER_WINS:
        return local.timestamp <= remote.timestamp ? local : remote;
      case ConflictResolution.MERGE: {
        const merged: Record<string, any> = { ...(local.after ?? {}), ...(remote.after ?? {}) };
        return { ...remote, after: merged };
      }
      case ConflictResolution.REJECT:
      default:
        return local;
    }
  }

  detectConflicts(localRecords: WALRecord[], remoteRecords: WALRecord[]): Conflict[] {
    const conflicts: Conflict[] = [];
    const remoteMap = new Map<string, WALRecord>();
    for (const r of remoteRecords) {
      if (r.tableName && r.rowId) {
        remoteMap.set(r.tableName + ':' + r.rowId, r);
      }
    }

    for (const local of localRecords) {
      if (!local.tableName || !local.rowId) continue;
      const key = local.tableName + ':' + local.rowId;
      const remote = remoteMap.get(key);
      if (!remote) continue;

      const conflictType = (local.type === 'DELETE' || remote.type === 'DELETE')
        ? ConflictType.DELETE_UPDATE
        : ConflictType.WRITE_WRITE;

      const resolution = this.resolve(local, remote);
      const conflict: Conflict = {
        type: conflictType,
        table: local.tableName,
        rowId: local.rowId,
        localRecord: local,
        remoteRecord: remote,
        resolvedBy: this.strategy,
        resolution,
      };
      conflicts.push(conflict);
      this.history.push(conflict);
    }

    return conflicts;
  }
}
