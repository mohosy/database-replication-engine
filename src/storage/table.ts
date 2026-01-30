// Storage engine: Table and Database

export type Row = Record<string, any> & { _id: string };

export interface ColumnDef {
  name: string;
  type?: string;
}

export class Table {
  public name: string;
  public columns: ColumnDef[];
  private rows: Map<string, Row> = new Map();
  private nextId: number = 0;

  constructor(name: string, columns: ColumnDef[]) {
    this.name = name;
    this.columns = columns;
  }

  insert(row: Record<string, any>): string {
    const id = row._id ?? `row_${++this.nextId}`;
    const fullRow: Row = { ...row, _id: id };
    this.rows.set(id, fullRow);
    return id;
  }

  update(id: string, changes: Record<string, any>): Row | null {
    const existing = this.rows.get(id);
    if (!existing) return null;
    const updated = { ...existing, ...changes, _id: id };
    this.rows.set(id, updated);
    return updated;
  }

  delete(id: string): boolean {
    return this.rows.delete(id);
  }

  get(id: string): Row | null {
    return this.rows.get(id) ?? null;
  }

  scan(predicate?: (row: Row) => boolean): Row[] {
    const all = [...this.rows.values()];
    return predicate ? all.filter(predicate) : all;
  }

  count(): number {
    return this.rows.size;
  }

  snapshot(): { name: string; columns: ColumnDef[]; rows: Row[] } {
    return { name: this.name, columns: [...this.columns], rows: [...this.rows.values()] };
  }

  restoreFromSnapshot(data: { rows: Row[] }): void {
    this.rows.clear();
    for (const row of data.rows) {
      this.rows.set(row._id, { ...row });
    }
  }
}

export interface DatabaseSnapshot {
  tables: { name: string; columns: ColumnDef[]; rows: Row[] }[];
  lsn: number;
  timestamp: number;
}

export class Database {
  private tables: Map<string, Table> = new Map();

  createTable(name: string, columns: ColumnDef[]): Table {
    if (this.tables.has(name)) throw new Error(`Table ${name} already exists`);
    const table = new Table(name, columns);
    this.tables.set(name, table);
    return table;
  }

  getTable(name: string): Table | null {
    return this.tables.get(name) ?? null;
  }

  listTables(): string[] {
    return [...this.tables.keys()];
  }

  snapshot(lsn: number = 0): DatabaseSnapshot {
    return {
      tables: [...this.tables.values()].map(t => t.snapshot()),
      lsn,
      timestamp: Date.now(),
    };
  }

  restoreFromSnapshot(snap: DatabaseSnapshot): void {
    this.tables.clear();
    for (const tSnap of snap.tables) {
      const table = new Table(tSnap.name, tSnap.columns);
      table.restoreFromSnapshot({ rows: tSnap.rows });
      this.tables.set(tSnap.name, table);
    }
  }
}
