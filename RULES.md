# RULES

1. **言語**: Rust のみ。tokio/serde/hyper/rustls 等の汎用クレートは許容。containerd・runc 等の外部オーケストレーション系バイナリ、および `ip`/`iptables`/`mount` コマンドの実行には依存しない(syscall/netlink を直接使う)。
2. **sans-IO とテスト**: コアのロジック(Raft 等)は通信・ディスク・時刻を持たない純関数的状態機械として書く。Raft は決定的シミュレーション(シード付き乱数、欠落・並べ替え・分断注入)を必須とし、新ロジックには最低1つのテストを付ける。
3. **unsafe**: syscall 境界に限定し、各ブロックに理由コメントを必須とする。
4. **静的検査**: `cargo clippy --all-targets -- -D warnings` と `cargo test` を通してからコミットする。
5. **リポジトリ構成**: org `fleetr-project` 配下にクレート単位の複数 repo(`fleetr-*`)、統合用 `fleetr`。repo 間は git 依存(開発中はローカル `[patch]` の path 指定)。
6. **コミット規約**: user.name=`Tsuji Riya` / user.email=`github@riya.work`。Co-Authored-By と Claude-Session 行は付けない。
7. **不確実事項**: 未検証の主張は「仮説」と明記し、検証手段を添える。
8. **PoC 先行**: veth/bridge、CRIU 相当、seccomp 自動生成は、本実装の前に最小 PoC で可否を確認し、結果を記録してから着手する。KCL も Step 0 直後に PoC(LSP・型エラー・Rust 組込み・バイナリサイズ)を行い、不十分なら Nickel に切り替える。
9. **環境前提**: cgroup は v1/v2 を起動時に検出して両対応。テスト用ワークロードは静的リンクのバイナリを OCI レイアウトとして自前生成し、レジストリ pull に依存させない。
10. **簡素さ優先**: 性能最適化より設計の単純さを優先する。先送りした項目は理由と再検討条件を `shortcut:` コメントまたは GOAL.md に残す。
