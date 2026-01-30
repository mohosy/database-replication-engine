import { WALRecord, WALRecordType, WALInput, createWALRecord } from './record';

export class WAL {
  private records: WALRecord[] = [];
  public currentLSN: number = 0;
  public flushedLSN: number = 0;
  private _checkpointLSN: number = 0;

  append(input: WALInput): WALRecord {
    this.currentLSN++;
    const rec = createWALRecord({ ...input, lsn: this.currentLSN });
    this.records.push(rec);
    return rec;
  }

  getRecordsAfter(lsn: number): WALRecord[] {
    return this.records.filter(r => r.lsn > lsn);
  }

  getRecord(lsn: number): WALRecord | undefined {
    return this.records.find(r => r.lsn === lsn);
  }

  flush(): void {
    this.flushedLSN = this.currentLSN;
  }

  checkpoint(): WALRecord {
    const rec = this.append({
      type: WALRecordType.CHECKPOINT,
      metadata: { checkpointLSN: this.currentLSN },
    });
    this._checkpointLSN = rec.lsn;
    this.flush();
    return rec;
  }

  getLatestLSN(): number {
    return this.currentLSN;
  }

  size(): number {
    return this.records.length;
  }

  truncateBefore(lsn: number): number {
    const before = this.records.length;
    this.records = this.records.filter(r => r.lsn >= lsn);
    return before - this.records.length;
  }

  getAllRecords(): WALRecord[] {
    return [...this.records];
  }
}
