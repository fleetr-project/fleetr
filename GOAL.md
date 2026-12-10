# GOAL

## 目的
耐障害性を持つ Kubernetes 相当の分散コンテナオーケストレータを、ネットワーク・DNS・Ingress・メトリクス等の周辺まで含めて全て Rust で自作する。
性能チューニングより「アルゴリズムと設計の簡素さ・近代化」を優先する。範囲が大きいため、縦に薄く動く MVP を作り段階的に拡張する。

用語: Raft=複数ノードで操作ログの順序を合意するアルゴリズム。MVCC=キーの更新を別リビジョンとして保持する多版型管理。sans-IO=通信・ディスクを持たず「入力→出力」の純関数として書く設計(決定的テストが可能)。

## スコープ
単一バイナリ `fleetr` (`server` / `agent` / `ctl` / `dev`)。

### Phase 1(コア)
- `fleetr-raft`: sans-IO Raft(pre-vote, check-quorum, ReadIndex, learner, 単一サーバ変更)
- `fleetr-store`: etcd 相当 KV(Raft ログ=WAL、メモリ上 MVCC、スナップショット+ログ圧縮)
- `fleetr-api`: revision 指定 watch、楽観排他(resourceVersion)、follower→leader 書込み転送
- `fleetr-ctrl` / `fleetr-sched` / `fleetr-agent`: Deployment、ノードリース失効→再スケジュール、filter→score→CAS bind
- `fleetr-runtime`: 自作 OCI ランタイム(namespaces, cgroup v1/v2, pivot_root, overlayfs)
- `fleetr-ctl`: apply / get / delete / logs
- リソース: Node / Pod / Deployment のみ
- 基盤に組み込む差別化機能: 時間旅行(`--at-rev`)、監査(`ctl audit`)、mTLS(`fleetr-pki`)、`fleetr dev` と `fleetr-sim`、`apply --dry-run` 差分、`dependsOn`
- 宣言言語: KCL(スキーマは Rust 型から `fleetr-schema` が生成)。PoC 不十分なら Nickel に切替

### Phase 2
CNI 相当(IPAM+bridge/veth)、Service プロキシ、クラスタ DNS、Ingress、メトリクス+TSDB、パッケージ/テンプレート、レジストリクライアント、joint consensus、RBAC、`fleetr-volume`(共有ストレージ)、`fleetr-logs`(ログ基盤)、`fleetr-migrate` 段階1・2、Raft 自己修復、自動ライブ退避、メトリクス駆動ロールバック、ノード自動パッキング、ゼロスケール。

### Phase 3
seccomp 自動生成(PoC 比較後)、プロセス状態チェックポイント/リストア(PoC で可否判定)。

## 非ゴール
- Kubernetes API 互換
- GPU 対応
- 巨大クラスタ向け性能
- ディスク LSM(データが小さいため明示的に先送り)

## 受け入れテスト(Phase 1、スクリプト化)
`server` 3 プロセス+`agent` 1 つで `replicas=2` の Deployment を apply し:
1. leader を `kill -9` → 数秒内に新 leader、書込み成功
2. Pod が維持される(reconcile)
3. 停止ノード再起動 → ログまたはスナップショットで追いつく
4. `cargo test`(Raft 決定的シミュレーション含む)と `cargo clippy -D warnings` が通る

## 機能別の成功基準
| 機能 | 成功基準 |
|---|---|
| Raft | 数千シードの障害注入シミュレーションで選出安全性・ログ一致・リーダー完全性が破れない |
| store/api | watch の再接続で欠落なし、古い revision は "too old" で再 list、CAS 競合を検出 |
| 時間旅行 | 保持窓内の任意 revision を読取り可、窓外は明示エラー |
| 監査 | 全書込みに主体と reason が残り、ログ圧縮後も `ctl audit` で追跡可 |
| runtime | 静的バイナリを namespace/cgroup 隔離で起動・停止(不可なら環境制約を記録し縮退) |
| volume/logs/migrate | 片系ノード kill でデータ保全、ログ再接続、移動中の書込みカウンタ欠損なし |
| 自動系(退避/ロールバック/ゼロスケール) | 障害注入シミュレータと偽メトリクスで検出遅延・誤動作率を測定し記録 |

## 未検証(仮説)
veth/mount namespace の可否、KCL 組込み API の安定性とサイズ、予兆検知の精度、CRIU 相当の実現範囲。いずれも PoC で検証してから採用を決める。
