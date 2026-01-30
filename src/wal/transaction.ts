import { WAL } from './log';
import { WALRecord, WALRecordType } from './record';

export interface Transaction {
  id: string;
  startLSN: number;
  status: 'active' | 'committed' | 'aborted';
  records: WALRecord[];
}

export class TransactionManager {
  private transactions: Map<string, Transaction> = new Map();
  private nextTxId: number = 0;
  private wal: WAL;

  constructor(wal: WAL) {
    this.wal = wal;
  }

  begin(): Transaction {
    const id = `tx_${++this.nextTxId}`;
    const beginRecord = this.wal.append({ type: WALRecordType.BEGIN_TX, txId: id });
    const tx: Transaction = {
      id,
      startLSN: beginRecord.lsn,
      status: 'active',
      records: [beginRecord],
    };
    this.transactions.set(id, tx);
    return tx;
  }

  addRecord(txId: string, record: WALRecord): void {
    const tx = this.transactions.get(txId);
    if (tx && tx.status === 'active') {
      tx.records.push(record);
    }
  }

  commit(txId: string): WALRecord {
    const tx = this.transactions.get(txId);
    if (!tx) throw new Error(`Transaction ${txId} not found`);
    if (tx.status !== 'active') throw new Error(`Transaction ${txId} is ${tx.status}`);
    tx.status = 'committed';
    const rec = this.wal.append({ type: WALRecordType.COMMIT_TX, txId });
    tx.records.push(rec);
    this.wal.flush();
    return rec;
  }

  abort(txId: string): { record: WALRecord; undone: WALRecord[] } {
    const tx = this.transactions.get(txId);
    if (!tx) throw new Error(`Transaction ${txId} not found`);
    if (tx.status !== 'active') throw new Error(`Transaction ${txId} is ${tx.status}`);
    tx.status = 'aborted';

    const undone: WALRecord[] = tx.records.filter(
      r => r.type === WALRecordType.INSERT || r.type === WALRecordType.UPDATE || r.type === WALRecordType.DELETE
    );

    const rec = this.wal.append({ type: WALRecordType.ABORT_TX, txId });
    tx.records.push(rec);
    return { record: rec, undone };
  }

  getTransaction(txId: string): Transaction | undefined {
    return this.transactions.get(txId);
  }

  getActiveTransactions(): Transaction[] {
    return [...this.transactions.values()].filter(t => t.status === 'active');
  }
}
