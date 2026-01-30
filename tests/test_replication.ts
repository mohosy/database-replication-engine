import { Table, Database } from '../src/storage/table';
import { WAL } from '../src/wal/log';
import { WALRecordType } from '../src/wal/record';
import { TransactionManager } from '../src/wal/transaction';
import { ReplicaNode, NodeRole, NodeState } from '../src/replica/node';
import { ConflictResolver, ConflictResolution, ConflictType } from '../src/replica/conflict';
import { ClusterManager } from '../src/cluster/manager';
import { ClusterMonitor, HealthStatus } from '../src/cluster/monitor';

// ── Storage tests ───────────────────────────────────────────────────

describe('Storage', () => {
  test('test_table_insert_get', () => {
    const t = new Table('users', [{ name: 'name' }]);
    const id = t.insert({ name: 'Alice' });
    const row = t.get(id);
    expect(row).not.toBeNull();
    expect(row!.name).toBe('Alice');
    expect(row!._id).toBe(id);
  });

  test('test_table_update', () => {
    const t = new Table('users', [{ name: 'name' }]);
    const id = t.insert({ name: 'Alice' });
    t.update(id, { name: 'Alice Updated' });
    expect(t.get(id)!.name).toBe('Alice Updated');
  });

  test('test_table_delete', () => {
    const t = new Table('users', [{ name: 'name' }]);
    const id = t.insert({ name: 'Alice' });
    expect(t.delete(id)).toBe(true);
    expect(t.get(id)).toBeNull();
    expect(t.count()).toBe(0);
  });

  test('test_table_scan_with_predicate', () => {
    const t = new Table('users', [{ name: 'age' }]);
    t.insert({ name: 'Alice', age: 30 });
    t.insert({ name: 'Bob', age: 20 });
    t.insert({ name: 'Charlie', age: 40 });
    const result = t.scan(r => r.age > 25);
    expect(result.length).toBe(2);
  });

  test('test_database_snapshot_restore', () => {
    const db = new Database();
    const t = db.createTable('users', [{ name: 'name' }]);
    t.insert({ name: 'Alice' });
    t.insert({ name: 'Bob' });
    const snap = db.snapshot(5);
    expect(snap.lsn).toBe(5);
    expect(snap.tables.length).toBe(1);
    expect(snap.tables[0].rows.length).toBe(2);

    const db2 = new Database();
    db2.restoreFromSnapshot(snap);
    expect(db2.listTables()).toContain('users');
    expect(db2.getTable('users')!.count()).toBe(2);
  });
});

// ── WAL tests ───────────────────────────────────────────────────────

describe('WAL', () => {
  test('test_wal_append_and_retrieve', () => {
    const wal = new WAL();
    const rec = wal.append({ type: WALRecordType.INSERT, tableName: 'users', rowId: 'r1' });
    expect(rec.lsn).toBe(1);
    expect(rec.type).toBe(WALRecordType.INSERT);
    expect(wal.currentLSN).toBe(1);
  });

  test('test_wal_records_after_lsn', () => {
    const wal = new WAL();
    wal.append({ type: WALRecordType.INSERT, tableName: 'a' });
    wal.append({ type: WALRecordType.INSERT, tableName: 'b' });
    wal.append({ type: WALRecordType.UPDATE, tableName: 'c' });
    const after = wal.getRecordsAfter(1);
    expect(after.length).toBe(2);
    expect(after[0].lsn).toBe(2);
  });

  test('test_wal_checkpoint', () => {
    const wal = new WAL();
    wal.append({ type: WALRecordType.INSERT });
    wal.append({ type: WALRecordType.INSERT });
    const cp = wal.checkpoint();
    expect(cp.type).toBe(WALRecordType.CHECKPOINT);
    expect(wal.flushedLSN).toBe(cp.lsn);
  });

  test('test_wal_truncate', () => {
    const wal = new WAL();
    wal.append({ type: WALRecordType.INSERT });
    wal.append({ type: WALRecordType.INSERT });
    wal.append({ type: WALRecordType.INSERT });
    const removed = wal.truncateBefore(2);
    expect(removed).toBe(1);
    expect(wal.size()).toBe(2);
  });
});

// ── Transaction tests ───────────────────────────────────────────────

describe('Transactions', () => {
  test('test_transaction_commit', () => {
    const wal = new WAL();
    const txMgr = new TransactionManager(wal);
    const tx = txMgr.begin();
    expect(tx.status).toBe('active');
    const commitRec = txMgr.commit(tx.id);
    expect(commitRec.type).toBe(WALRecordType.COMMIT_TX);
    expect(txMgr.getTransaction(tx.id)!.status).toBe('committed');
  });

  test('test_transaction_abort_undo', () => {
    const wal = new WAL();
    const txMgr = new TransactionManager(wal);
    const tx = txMgr.begin();
    // Simulate adding a data record
    const dataRec = wal.append({ type: WALRecordType.INSERT, txId: tx.id, tableName: 'users', rowId: 'r1' });
    txMgr.addRecord(tx.id, dataRec);
    const { record, undone } = txMgr.abort(tx.id);
    expect(record.type).toBe(WALRecordType.ABORT_TX);
    expect(undone.length).toBe(1);
    expect(txMgr.getTransaction(tx.id)!.status).toBe('aborted');
  });
});

// ── Replication tests ───────────────────────────────────────────────

describe('Replication', () => {
  function createCluster() {
    const cluster = new ClusterManager({ replicationFactor: 3 });
    const leader = cluster.addNode('leader');
    leader.database.createTable('users', [{ name: 'name' }]);
    const f1 = cluster.addNode('follower-1');
    const f2 = cluster.addNode('follower-2');
    return { cluster, leader, f1, f2 };
  }

  test('test_leader_write_replicates', () => {
    const { leader, f1, f2 } = createCluster();
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Alice' } });
    expect(f1.query('users').length).toBe(1);
    expect(f2.query('users').length).toBe(1);
    expect(f1.query('users')[0].name).toBe('Alice');
  });

  test('test_follower_rejects_writes', () => {
    const { f1 } = createCluster();
    const result = f1.execute({ type: 'INSERT', table: 'users', row: { name: 'X' } });
    expect(result.success).toBe(false);
    expect(result.error).toContain('not leader');
  });

  test('test_follower_incremental_sync', () => {
    const { leader, f1 } = createCluster();
    // Disconnect follower temporarily
    leader.followers = leader.followers.filter(f => f.id !== f1.id);
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Alice' } });
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Bob' } });
    expect(f1.query('users').length).toBe(0);
    // Resync
    const count = f1.incrementalSync(leader);
    expect(count).toBeGreaterThan(0);
    expect(f1.query('users').length).toBe(2);
  });

  test('test_full_sync_snapshot', () => {
    const { leader, f1 } = createCluster();
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Alice' } });
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Bob' } });
    // Reset follower
    f1.database.restoreFromSnapshot({ tables: [], lsn: 0, timestamp: 0 });
    expect(f1.query('users').length).toBe(0);
    f1.fullSync(leader);
    expect(f1.query('users').length).toBe(2);
  });

  test('test_replication_lag', () => {
    const { leader, f1 } = createCluster();
    // Disconnect
    leader.followers = [];
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Alice' } });
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Bob' } });
    f1.leader = leader;
    expect(f1.getReplicationLag()).toBeGreaterThan(0);
  });

  test('test_node_offline_online', () => {
    const node = new ReplicaNode('n1', 'test', NodeRole.LEADER);
    expect(node.state).toBe(NodeState.ONLINE);
    node.goOffline();
    expect(node.state).toBe(NodeState.OFFLINE);
    node.goOnline();
    expect(node.state).toBe(NodeState.ONLINE);
  });

  test('test_multiple_tables', () => {
    const { leader, f1 } = createCluster();
    leader.database.createTable('orders', [{ name: 'amount' }]);
    leader.execute({ type: 'INSERT', table: 'users', row: { name: 'Alice' } });
    leader.execute({ type: 'INSERT', table: 'orders', row: { amount: 100 } });
    expect(f1.query('users').length).toBe(1);
    expect(f1.query('orders').length).toBe(1);
  });
});

// ── Cluster tests ───────────────────────────────────────────────────

describe('Cluster', () => {
  test('test_leader_election_highest_lsn', () => {
    const cluster = new ClusterManager();
    const n1 = cluster.addNode('n1');
    n1.database.createTable('t', []);
    const n2 = cluster.addNode('n2');

    // Give n1 some writes
    n1.execute({ type: 'INSERT', table: 't', row: { x: 1 } });
    n1.execute({ type: 'INSERT', table: 't', row: { x: 2 } });

    // Force election — n1 has higher LSN
    n1.demoteToFollower();
    cluster.leader = null;
    const elected = cluster.electLeader();
    expect(elected.appliedLSN).toBeGreaterThanOrEqual(n2.appliedLSN);
  });

  test('test_failover', () => {
    const cluster = new ClusterManager();
    const l = cluster.addNode('leader');
    l.database.createTable('t', []);
    cluster.addNode('f1');
    cluster.addNode('f2');
    l.execute({ type: 'INSERT', table: 't', row: { x: 1 } });

    const newLeader = cluster.failover();
    expect(newLeader.role).toBe(NodeRole.LEADER);
    expect(newLeader.id).not.toBe(l.id);
    expect(l.state).toBe(NodeState.OFFLINE);
  });

  test('test_split_brain_detection', () => {
    const cluster = new ClusterManager();
    const n1 = cluster.addNode('n1');
    n1.database.createTable('t', []);
    const n2 = cluster.addNode('n2');
    // Simulate split-brain
    n2.promoteToLeader();
    expect(cluster.detectSplitBrain()).toBe(true);
  });

  test('test_partition_and_heal', () => {
    const cluster = new ClusterManager();
    const l = cluster.addNode('leader');
    l.database.createTable('t', []);
    const f = cluster.addNode('follower');
    l.execute({ type: 'INSERT', table: 't', row: { x: 1 } });

    cluster.simulatePartition([f.id]);
    expect(f.state).toBe(NodeState.OFFLINE);

    cluster.healPartition();
    expect(f.state).toBe(NodeState.ONLINE);
  });
});

// ── Conflict tests ──────────────────────────────────────────────────

describe('Conflicts', () => {
  test('test_conflict_last_writer_wins', () => {
    const resolver = new ConflictResolver(ConflictResolution.LAST_WRITER_WINS);
    const local = { lsn: 1, type: WALRecordType.UPDATE, timestamp: 1000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'local' } };
    const remote = { lsn: 2, type: WALRecordType.UPDATE, timestamp: 2000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'remote' } };
    const winner = resolver.resolve(local, remote);
    expect(winner.after!.name).toBe('remote');
  });

  test('test_conflict_detection', () => {
    const resolver = new ConflictResolver();
    const local = [
      { lsn: 1, type: WALRecordType.UPDATE, timestamp: 1000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'A' } },
      { lsn: 2, type: WALRecordType.INSERT, timestamp: 1001, tableName: 'users', rowId: 'r2', before: null, after: { name: 'B' } },
    ];
    const remote = [
      { lsn: 3, type: WALRecordType.UPDATE, timestamp: 2000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'X' } },
    ];
    const conflicts = resolver.detectConflicts(local, remote);
    expect(conflicts.length).toBe(1);
    expect(conflicts[0].type).toBe(ConflictType.WRITE_WRITE);
    expect(conflicts[0].rowId).toBe('r1');
  });
});

// ── Monitor tests ───────────────────────────────────────────────────

describe('Monitor', () => {
  test('test_cluster_health_check', () => {
    const cluster = new ClusterManager();
    const l = cluster.addNode('leader');
    l.database.createTable('t', []);
    cluster.addNode('f1');
    const monitor = new ClusterMonitor();
    const health = monitor.checkCluster(cluster);
    expect(health.overall).toBe(HealthStatus.HEALTHY);
    expect(health.nodes.length).toBe(2);
  });
});
