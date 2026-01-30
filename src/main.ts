#!/usr/bin/env node
import { ClusterManager } from './cluster/manager';
import { ClusterMonitor, HealthStatus } from './cluster/monitor';
import { ConflictResolver, ConflictResolution } from './replica/conflict';
import { ReplicaNode, NodeRole, NodeState } from './replica/node';
import { WALRecordType } from './wal/record';

const C = {
  reset: '\x1b[0m', bold: '\x1b[1m', dim: '\x1b[2m',
  red: '\x1b[31m', green: '\x1b[32m', yellow: '\x1b[33m',
  blue: '\x1b[34m', magenta: '\x1b[35m', cyan: '\x1b[36m',
  white: '\x1b[37m', bgBlue: '\x1b[44m', bgGreen: '\x1b[42m', bgRed: '\x1b[41m',
};

function banner(): void {
  console.log(C.cyan + C.bold + '\n  ========================================================');
  console.log('         DATABASE REPLICATION ENGINE v1.0.0');
  console.log('   WAL . Leader-Follower . Failover . Conflict Res.');
  console.log('  ========================================================' + C.reset + '\n');
}

function section(title: string): void {
  console.log('\n' + C.bgBlue + C.white + C.bold + ' ' + title + ' ' + C.reset + '\n');
}

function ok(msg: string): void { console.log('  ' + C.green + 'v' + C.reset + ' ' + msg); }
function info(msg: string): void { console.log('  ' + C.cyan + '>' + C.reset + ' ' + msg); }
function warn(msg: string): void { console.log('  ' + C.yellow + '!' + C.reset + ' ' + msg); }
function errMsg(msg: string): void { console.log('  ' + C.red + 'x' + C.reset + ' ' + msg); }

function showTable(headers: string[], rows: string[][]): void {
  const widths = headers.map((h, i) =>
    Math.max(h.length, ...rows.map(r => (r[i] || '').length))
  );
  const line = (row: string[]) => row.map((c, i) => (' ' + (c || '').padEnd(widths[i]) + ' ')).join('|');
  const sep = widths.map(w => '-'.repeat(w + 2)).join('+');
  console.log('  ' + sep);
  console.log('  ' + C.bold + line(headers) + C.reset);
  console.log('  ' + sep);
  for (const r of rows) console.log('  ' + line(r));
  console.log('  ' + sep);
}

async function demo(): Promise<void> {
  banner();

  section('1. Create 3-Node Cluster');
  const cluster = new ClusterManager({ replicationFactor: 3, syncMode: 'sync' });
  const leader = cluster.addNode('node-alpha');
  leader.database.createTable('users', [{ name: 'name' }, { name: 'email' }, { name: 'age' }]);
  leader.database.createTable('orders', [{ name: 'product' }, { name: 'amount' }]);
  const follower1 = cluster.addNode('node-beta');
  const follower2 = cluster.addNode('node-gamma');
  ok('Cluster created: ' + cluster.nodes.size + ' nodes');
  ok('Leader: ' + leader.name);
  ok('Followers: ' + follower1.name + ', ' + follower2.name);

  section('2. Cluster Topology');
  console.log(cluster.getTopologyAscii());

  section('3. Execute Writes on Leader');
  const writes = [
    { type: 'INSERT' as const, table: 'users', row: { name: 'Alice', email: 'alice@db.io', age: 30 } },
    { type: 'INSERT' as const, table: 'users', row: { name: 'Bob', email: 'bob@db.io', age: 25 } },
    { type: 'INSERT' as const, table: 'users', row: { name: 'Charlie', email: 'charlie@db.io', age: 35 } },
    { type: 'INSERT' as const, table: 'orders', row: { product: 'Widget', amount: 99.99 } },
    { type: 'INSERT' as const, table: 'orders', row: { product: 'Gadget', amount: 149.99 } },
  ];
  for (const w of writes) {
    const result = leader.execute(w);
    if (result.success) ok(w.type + ' into ' + w.table + ': LSN=' + result.lsn);
    else errMsg('Failed: ' + result.error);
  }
  info('WAL size: ' + leader.wal.size() + ' records, current LSN: ' + leader.wal.currentLSN);

  section('4. Replication Status');
  showTable(['Node', 'Role', 'State', 'Applied LSN', 'Lag'],
    [...cluster.nodes.values()].map(n => [n.name, n.role, n.state, String(n.appliedLSN), String(n.getReplicationLag())])
  );

  section('5. Query All Nodes');
  for (const [, node] of cluster.nodes) {
    const users = node.query('users');
    info(node.name + ' (' + node.role + '): ' + users.length + ' users');
  }

  section('6. Update and Delete');
  const users = leader.query('users');
  if (users.length > 0) {
    const upd = leader.execute({ type: 'UPDATE', table: 'users', id: users[0]._id, changes: { age: 31 } });
    ok('Updated ' + users[0].name + ': age -> 31, LSN=' + upd.lsn);
  }
  if (users.length > 2) {
    const del = leader.execute({ type: 'DELETE', table: 'users', id: users[2]._id });
    ok('Deleted ' + users[2].name + ', LSN=' + del.lsn);
  }

  section('7. Simulate Leader Failure');
  const oldLeaderName = leader.name;
  warn('Taking ' + oldLeaderName + ' offline...');
  leader.goOffline();
  errMsg(oldLeaderName + ' is now OFFLINE');

  section('8. Automatic Failover');
  const newLeader = cluster.failover();
  ok('New leader elected: ' + newLeader.name + ' (LSN=' + newLeader.appliedLSN + ')');
  console.log(cluster.getTopologyAscii());

  section('9. Continue Writes on New Leader');
  if (!newLeader.database.getTable('users')) {
    newLeader.database.createTable('users', [{ name: 'name' }, { name: 'email' }, { name: 'age' }]);
  }
  const r = newLeader.execute({ type: 'INSERT', table: 'users', row: { name: 'Diana', email: 'diana@db.io', age: 28 } });
  ok('INSERT on new leader: LSN=' + r.lsn);

  section('10. Recovery - Bring Old Leader Back');
  leader.goOnline();
  leader.demoteToFollower();
  leader.leader = newLeader;
  newLeader.followers.push(leader);
  leader.fullSync(newLeader);
  ok(oldLeaderName + ' recovered via full sync, LSN=' + leader.appliedLSN);
  console.log(cluster.getTopologyAscii());

  section('11. Split-Brain Detection');
  follower1.promoteToLeader();
  warn('Manually promoted follower to leader - simulating split-brain');
  const hasSplit = cluster.detectSplitBrain();
  errMsg('Split-brain detected: ' + hasSplit);

  section('12. Heal Split-Brain');
  cluster.healSplitBrain();
  ok('Split-brain healed. Leader: ' + (cluster.leader ? cluster.leader.name : 'none'));
  console.log(cluster.getTopologyAscii());

  section('13. Transactions');
  if (cluster.leader) {
    const txMgr = cluster.leader.txManager;
    const tx1 = txMgr.begin();
    ok('Transaction ' + tx1.id + ' started');
    const commitRec = txMgr.commit(tx1.id);
    ok('Transaction ' + tx1.id + ' committed at LSN=' + commitRec.lsn);

    const tx2 = txMgr.begin();
    ok('Transaction ' + tx2.id + ' started');
    const abortResult = txMgr.abort(tx2.id);
    warn('Transaction ' + tx2.id + ' aborted at LSN=' + abortResult.record.lsn);
  }

  section('14. Conflict Resolution');
  const resolver = new ConflictResolver(ConflictResolution.LAST_WRITER_WINS);
  const conflicts = resolver.detectConflicts(
    [{ lsn: 1, type: WALRecordType.UPDATE, timestamp: 1000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'Alice-local' } }],
    [{ lsn: 2, type: WALRecordType.UPDATE, timestamp: 2000, tableName: 'users', rowId: 'r1', before: null, after: { name: 'Alice-remote' } }],
  );
  for (const c of conflicts) {
    info('Conflict on ' + c.table + ':' + c.rowId + ' - ' + c.type + ', resolved: ' + c.resolvedBy);
    info('Winner: ' + JSON.stringify(c.resolution.after));
  }

  section('15. Cluster Health Report');
  const monitor = new ClusterMonitor();
  const health = monitor.checkCluster(cluster);
  const statusColor = health.overall === HealthStatus.HEALTHY ? C.green
    : health.overall === HealthStatus.DEGRADED ? C.yellow : C.red;
  console.log('  Overall: ' + statusColor + C.bold + health.overall + C.reset);
  showTable(['Node', 'Health', 'Lag', 'State'],
    health.nodes.map(n => {
      const node = cluster.nodes.get(n.nodeId)!;
      return [node.name, n.status, String(n.replicationLag), node.state];
    })
  );
  const alerts = monitor.getAlerts(cluster);
  if (alerts.length > 0) {
    info('Alerts:');
    for (const a of alerts) warn(a);
  } else {
    ok('No alerts');
  }

  section('16. Replication Stats');
  showTable(['Node', 'Role', 'LSN', 'WAL Size', 'Tables'],
    [...cluster.nodes.values()].map(n => [
      n.name, n.role, String(n.appliedLSN), String(n.wal.size()),
      n.database.listTables().join(', '),
    ])
  );

  console.log('\n' + C.green + C.bold + '  Demo complete.' + C.reset + '\n');
}

function clusterStatus(): void {
  banner();
  section('Cluster Status');
  const cluster = new ClusterManager();
  const n1 = cluster.addNode('primary');
  n1.database.createTable('demo', [{ name: 'val' }]);
  cluster.addNode('replica-1');
  cluster.addNode('replica-2');
  console.log(cluster.getTopologyAscii());
  console.log(JSON.stringify(cluster.getClusterStatus(), null, 2));
}

function bench(): void {
  banner();
  section('Replication Benchmark');
  const cluster = new ClusterManager({ syncMode: 'sync' });
  const l = cluster.addNode('bench-leader');
  l.database.createTable('bench', [{ name: 'value' }]);
  cluster.addNode('bench-f1');
  cluster.addNode('bench-f2');

  const OPS = 1000;
  const start = Date.now();
  for (let i = 0; i < OPS; i++) {
    l.execute({ type: 'INSERT', table: 'bench', row: { value: i } });
  }
  const elapsed = Date.now() - start;
  const opsPerSec = Math.round(OPS / (elapsed / 1000));
  ok(OPS + ' replicated writes in ' + elapsed + 'ms');
  ok('Throughput: ' + opsPerSec + ' ops/sec');
  ok('Leader WAL: ' + l.wal.size() + ' records');
  showTable(['Node', 'Rows', 'LSN', 'Lag'],
    [...cluster.nodes.values()].map(n => [
      n.name, String(n.database.getTable('bench')?.count() ?? 0),
      String(n.appliedLSN), String(n.getReplicationLag()),
    ])
  );
}

const cmd = process.argv[2] || 'demo';
switch (cmd) {
  case 'demo': demo().catch(console.error); break;
  case 'cluster': clusterStatus(); break;
  case 'bench': bench(); break;
  default:
    banner();
    console.log('Usage: database-replication-engine [demo|cluster|bench]');
}
