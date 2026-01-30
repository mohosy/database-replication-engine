export enum WALRecordType {
  INSERT = 'INSERT',
  UPDATE = 'UPDATE',
  DELETE = 'DELETE',
  BEGIN_TX = 'BEGIN_TX',
  COMMIT_TX = 'COMMIT_TX',
  ABORT_TX = 'ABORT_TX',
  CHECKPOINT = 'CHECKPOINT',
  SCHEMA_CHANGE = 'SCHEMA_CHANGE',
}

export interface WALRecord {
  lsn: number;
  type: WALRecordType;
  timestamp: number;
  txId?: string;
  tableName?: string;
  rowId?: string;
  before?: Record<string, any> | null;
  after?: Record<string, any> | null;
  metadata?: Record<string, any>;
}

export type WALInput = Partial<WALRecord> & { type: WALRecordType };

export function createWALRecord(partial: WALInput): WALRecord {
  return {
    lsn: partial.lsn ?? 0,
    type: partial.type,
    timestamp: partial.timestamp ?? Date.now(),
    txId: partial.txId,
    tableName: partial.tableName,
    rowId: partial.rowId,
    before: partial.before ?? null,
    after: partial.after ?? null,
    metadata: partial.metadata,
  };
}

export function serializeRecord(r: WALRecord): string {
  return JSON.stringify(r);
}

export function deserializeRecord(s: string): WALRecord {
  return JSON.parse(s) as WALRecord;
}
