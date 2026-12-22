# Alopex リリース手順書

## 概要

このドキュメントは Alopex プロジェクトのリリース手順を説明します。

## リリース完了の判定

1. **リリース候補**　各担当は自分の成果物の受入条件を検証し、対象リビジョンと証跡を記録した時点で個別 issue を閉じる。管理 issue の閉鎖、リリース完了、最終合成、配布後確認を個別 issue の完了条件に含めない。管理 issue は閉じた issue の証拠を集約し、最終候補でしかできない検証と以後の工程確認を所有する。開始時の対象一覧と照合し、未達は同じ版で解決する。次版への移動・複製・引き継ぎは禁止する。
2. **タグ作成・外部公開の直前**　対象マイルストーンは OPEN、所属する OPEN issue はリリース管理 issue ちょうど1件であることを確認する。v0.8.18 の管理 issue は #915。閉鎖済み管理 issue、他の OPEN issue、検査失敗はいずれも公開停止とする。
3. **公開後確認・main 統合**　配布資産の実取得と認定済みハッシュの照合、main へのリリース SHA の包含・必須 CI、後片付けを管理 issue のチェックリストで検収する。main 以降の責務はこの1件が所有する。
4. **版の完了**　管理 issue を閉じ、マイルストーンを閉じる。次の読み取り専用検査で対象版と所属、双方の CLOSED、OPEN 件数0を確認する。未達または取得失敗ならリリースは未完了とする。

```bash
bash scripts/release/check-milestone-completion.sh vX.Y.Z MILESTONE_NUMBER TRACKER_ISSUE_NUMBER
```

## バージョン管理

### Workspace 継承

全クレートのバージョンは `Cargo.toml` の `[workspace.package]` で一元管理されています。

```toml
[workspace.package]
version = "X.Y.Z"  # 唯一の release version 入力
```

### クレート一覧

| クレート | 説明 | 依存関係 |
|---------|------|---------|
| `alopex-core` | コアストレージエンジン | なし（最初に公開） |
| `alopex-sql` | SQL パーサー | alopex-core |
| `alopex-dataframe` | DataFrame エンジン | alopex-core |
| `alopex-embedded` | 組み込みDB インターフェース | alopex-core, alopex-sql, alopex-dataframe |
| `alopex-cluster` | クラスタメタデータ契約（cluster-aware foundation） | なし（chirps は optional feature） |
| `alopex-server` | サーバーコンポーネント | alopex-core, alopex-sql, alopex-cluster |
| `alopex-cli` | CLI ツール | alopex-core, alopex-embedded |
| `alopex-tools` | 開発ツール | （crates.io 非公開） |

### 公開順序

依存関係により、以下の順序で公開する必要があります（`.github/workflows/release.yml` の `publish-crates` ジョブと一致させること）：

```
alopex-core → alopex-sql → alopex-dataframe → alopex-cluster → alopex-embedded → alopex-server → alopex-cli
```

## main へのマージの原則

**公開していない開発途中の変更を main にマージしない。**
main の製品コードは、公開済みの版の内容に、下の例外を加えたものに保つ。
改修の PR は `integration/vX.Y.Z-candidate` に向け、公開後にまとめて main へ統合する。
main への変更は PR で行い、直接 push しない。

製品コードは、`crates/` と `vendor/` のうち出荷物の元になるファイルを指す
（crates.io に公開しない `crates/alopex-tools` は含めない）。
次の変更は、公開前でも main に向けてよい。

| 例外 | 範囲 |
|------|------|
| 文書 | `README.md`、各 `*.md`、`docs/`、`docs-internal/` |
| テスト・例 | crate の `tests/`、`benches/`、`examples/`、`fuzz/` など |
| CI とリリース用の道具 | `.github/`、`scripts/`、`formal/` |
| 依存の修正 | `Cargo.toml`、`Cargo.lock`、`deny.toml`、`pyproject.toml` |
| 取り消し | 誤ってマージした変更を、直近の公開版の内容へ戻す |

次の2つは製品コードを含むため、扱いを分ける。

- **公開後の統合**: 公開済みの版を main へ統合する（手順 6）。
- **管理者が認める例外**: 依存の修正に伴う製品コードの追従など。管理者が判断し、
  理由を PR に書いて `main-product-change-exception` ラベルを付ける。
  エージェントは、利用者の明示の承認なしにこのラベルを付けない。

版番号の更新は依存の修正ではない。候補ブランチで行う。

### 機械検査（Main Merge Scope）

main 向けの PR では `.github/workflows/main-merge-scope.yml` が
`scripts/release/check_main_merge_scope.py` を実行し、マージ後に製品コードが
公開版と食い違う PR を失敗にする。検査の本体は main 側のものを使い、PR の内容は
git のデータとして読むだけで実行しない。
公開後の統合を許可するには、正式 GitHub Release に加えて、同じ版・タグ・SHA の
成功した公開検証レポートが `alopex-db/docs@main` に必要となる。
統合される製品ファイルは同じ公開版を基準に照合する。

検査が通っても、原則を満たすとは限らない。次は検査できないため、レビューで確認する。

- 例外の置き場所（テスト、CI、`Cargo.toml` など）の中身。版番号や feature の変更も通る。
- `src/` 内に書いたテストだけの変更は製品コードと判定するため、ラベルが必要になる。
- 公開後の統合で競合を手で解決したファイルは失敗になる。内容を確認してラベルを付ける。
- 管理者権限での強制マージと直接 push は止められない。
- ラベルは後から push した変更にも効く。内容が変わったら付け直して判断する。

## 現行リリース契約

対象版は `Cargo.toml` の `[workspace.package].version` からのみ取得する。
リリースの同一性は、ブランチへの所属ではなくコミット SHA で決める
（[release-pipeline-responsibilities](docs/release-pipeline-responsibilities.md)）。
順序は次のとおり。

1. `integration/vX.Y.Z-candidate` で改修を集め、公開する SHA を固定する
2. その SHA に RC タグ `vX.Y.Z-rc.N` を打ち、配布物を作って認定する
3. 同じ SHA に正式タグ `vX.Y.Z` を打ち、認定済みの同じバイト列を公開する
4. 公開後の確認をする
5. 公開した内容を main へ統合する

未公開のローカル生成物や合成コミットを公開入力にしてはならない。
個別の workflow や script に対象版を直書きしない。

### パーサー資産の不変条件

- Alopex SQL parser の FFI 契約は `0.15.0` とする。この識別子は Alopex
  リリース内の互換メタデータであり、独立した parser リリース lane ではない。
- Linux x86_64、macOS x86_64、macOS arm64、Windows x86_64 の4ターゲットを
  Nim 2.2.10 / Nimble 0.22.3 で個別にビルドし、各ターゲットの native smoke
  と SHA-256 検証を通過させてからアップロードする。
- `parser-vendor-manifest.json` は追跡済みの入力を記録し、公開後に
  `parser-assets-v${version}.json` がタグの peeled SHA、マニフェスト、アーカイブ、
  ライブラリ digest を同一性付きで束ねる。手作業コピーや別ビルドで補っては
  ならない。
- Python 配布物は公開済み Alopex parser 資産を取得して package-local
  `alopex/native/` に配置する。Python ジョブで Nim を再ビルドせず、任意の
  外部ライブラリディレクトリをローダー入力にしない。
- Rust向けcrate資産は各targetの静的parser archive（Linux/macOS `.a`、Windows
  MSVC `.lib`）を同じtarget recordとSHA-256で検証し、`#[link(kind = "static", modifiers = "+bundle")]`
  で`alopex-sql`へ取り込む。共有parser libraryはPython wheel専用であり、公開版
  `alopex-embedded`の実行に`LD_LIBRARY_PATH`や利用者側rpathを要求してはならない。
- 追跡済み v0.8.4 / contract-0.4.0 vendor bytes と sidecar は履歴資産として
  書き換えない。release staging だけが新規4ターゲットの contract-0.15.0
  archive から library/sidecar/manifest を展開し、`build_support.rs` の Alopex
  version と manifest SHA pin を同時に更新する。

### 公開順序と失敗時の扱い

1. RC で、固定した SHA から crate、parser 資産、Python 配布物を作って認定する。
2. 正式公開では作り直さず、認定済みの core crate を依存順に公開する。
3. core の公開成功を確認してから Python wheel/sdist を公開する。
4. 公開物が何も出ていない段階の失敗・中止は、実行中の workflow を止め、公開物が
   ないことを確認して未公開のリリースタグを削除し、修正した候補でタグ付けから
   やり直す。
5. 公開物が一つでも出た後は、タグ・版・バイト列を削除・再作成せず、同じ識別子を
   使った修復を行う。失敗した RC タグは動かさず、次の RC 番号を使う。

ゲートが不合格なら公開を開始しない。生成物、Cargo target、Nimble cache、
hook 用 target は invocation 所有範囲を記録し、完了後にその範囲だけを削除する。
Umbrella 全体と各 target/cache の合計は常に 50 GiB 以下であることを `du -sb`
で確認する。

## リリースワークフロー

### タグ形式

| プロジェクト | タグ形式 | 例 |
|-------------|---------|-----|
| alopex | `v{major}.{minor}.{patch}` | `vX.Y.Z` |

### v0.7.0 の製品契約（当時の記録。現行の手順ではない）

v0.7.0 は single-node compatible cluster-aware release として扱う。

安定仕様:

- 既定の Embedded / Server / SQL / DataFrame / Python surface は v0.6 互換の
  single-node behavior を維持する。
- `alopex-cluster` は node identity、membership lifecycle、placement metadata、
  routing diagnostics、cluster status schema を所有する。
- Server / CLI / Python は同じ cluster status schema を観測する。
- Query Router は live database では `local_only` または
  `future_distributed_execution_required` を返す。production remote execution は
  実行しない。
- DataFrame P3 は string / datetime / list namespace primitives を提供する。

Migration contract:

- cluster-aware mode は明示設定された場合だけ有効になる。
- v0.7 metadata initialization / upgrade は再実行しても安全であることを gate で
  検証する。
- v0.8 は v0.7 の metadata / status / routing contracts に Metadata Raft と
  Raft DDL を接続する。
- v0.9 は v0.7 の logical shard/range model と routing target contract に
  Multi-Raft、distributed transaction、Changefeed を接続する。

Out of scope for v0.7.0:

- production remote scatter-gather execution
- Raft-backed metadata consensus
- distributed transactions
- alopex-py Client / Transaction / ConnectionPool API

### 自動化される処理

`v*` タグの push で `.github/workflows/release.yml` が起動する。どちらのタグも
annotated tag であること、および対象 SHA で `ci.yml` が成功していることを確認してから進む。

RC タグ（`vX.Y.Z-rc.N`）:

1. CLI と parser 資産のビルド
2. GitHub の prerelease の作成
3. crate アーカイブの作成と Python 配布物の認定
4. 認定した資産の `candidate-manifest.json` への記録

正式タグ（`vX.Y.Z`、ビルドし直さない）:

1. 同じ SHA の RC と manifest の照合
2. crates.io への公開（依存順）
3. GitHub Release の作成
4. Python タグ `alopex-py-vX.Y.Z` の作成と PyPI への公開
5. 公開物の確認と、レポートの `alopex-db/docs@main` への反映

## リリース手順

### 候補の正式性能計測を開始する前に

#712 の52回比較と #684 の54セル計測は、同じ候補SHAで各ケースを予備1回ずつ測り、段階別内訳を対象issueに記録してから開始する。いずれかが目標の2倍を超えれば正式計測を開始せず、原因特定と修正に戻る。正式結果を記録するときは、先に残した予備記録へのリンクを添える。判定式と記録項目は[性能計測手順](docs/release/performance-pilot.md)に従う。

### 1. 候補ブランチを作る

main から `integration/vX.Y.Z-candidate` を専用の worktree で作り、
`Cargo.toml` の `[workspace.package].version` と workspace 内の依存版を更新する。
project root は `main` のまま固定する。

```bash
VERSION=X.Y.Z
git fetch origin
git worktree add ".wt/v${VERSION}-candidate" -b "integration/v${VERSION}-candidate" origin/main
```

改修の PR はこの候補ブランチへマージする。main へはマージしない。

### 2. 公開する SHA を固定する

候補の受入を終え、次を同じ SHA で確認する。

- `ci.yml`（`integration/**` への push で起動）などの必須検査が成功している
- 版ごとの受入条件を満たし、`CHANGELOG.md` とリリースノートがそろっている

以後の工程は、この 40 桁の SHA を対象にする。候補に変更が入ったら SHA を固定し直す。

### 3. RC を認定する

タグ作成と push は公開の操作であり、利用者の承認を得てから行う。
`safe-tag.sh` はタグが未使用であることと対象 commit を確認するだけで、タグは作らない。

```bash
SHA="ここを手順 2 で固定した 40 桁の SHA に置き換える"
./scripts/release/safe-tag.sh "v${VERSION}-rc.1" "${SHA}"
git tag -a "v${VERSION}-rc.1" "${SHA}" -m "Release candidate v${VERSION}-rc.1"
git push origin "v${VERSION}-rc.1"
```

release workflow の成功と、prerelease の資産と manifest を確認する。

### 4. 正式公開する

RC を認定した**同じ SHA** に正式タグを打つ。main へのマージは要らない。

```bash
./scripts/release/safe-tag.sh "v${VERSION}" "${SHA}"
git tag -a "v${VERSION}" "${SHA}" -m "Release v${VERSION}"
git push origin "v${VERSION}"
```

### 5. 公開を確認する

- [ ] release workflow と Python の公開が成功
- [ ] GitHub Release に認定済みの資産がある
- [ ] crates.io と PyPI に対象版がある
- [ ] 公開物の確認レポートが `alopex-db/docs@main` にある

### 6. main へ統合する

手順 5 を終えてから、公開した内容を main への PR にする。

- タグの SHA が main の祖先になるよう、**merge commit** でマージする
  （squash と rebase は使わない）。
- main が候補より進んでいて PR を最新化する必要があるときは、公開した SHA から
  統合用のブランチを作り、そこへ main をマージする。タグは動かさない。
  追加の製品変更は入れない。
- main の必須検査を通してマージする。

```bash
git fetch origin --tags
git merge-base --is-ancestor "v${VERSION}" origin/main
```

マージ後の main の CI と上の祖先関係を確認する。候補ブランチは削除するか、
保持する理由と owner、終了条件を `CHANGELOG.md`、統合 PR、またはリリースノートに残す。

## トラブルシューティング

公開の途中で失敗した場合は「公開順序と失敗時の扱い」に従う。手元で
`cargo publish` を実行しない（認定した crate と別のバイト列になる）。

### "crate version already exists"

原因: 同じバージョンが既に公開済み

対処: 公開済みのバイト列が認定した資産と一致するかを確認する。一致すれば同じ版の
修復を続け、一致しなければ新しいパッチ版にする。

### CI 失敗

修正は PR で候補ブランチへマージし、新しい SHA で手順 2 からやり直す。
RC タグを打った後なら、次の RC 番号を使う。main への直接 push やタグの打ち直しで
直さない。

## 関連ドキュメント

- [GitHub Actions ワークフロー](.github/workflows/release.yml)
- [CI ワークフロー](.github/workflows/ci.yml)
- [Pre-commit フック設定](scripts/setup-hooks.sh)
- [v0.7 Cluster-aware Foundation](docs/cluster-aware-foundation.md)

## 変更履歴

| 日付 | バージョン | 変更内容 |
|------|-----------|---------|
| 2024-12-17 | v0.3.0 | 初回 crates.io リリース準備 |
| 2026-11-29 | - | 候補ブランチで公開してから main へ統合する現行の順序へ改訂し、main へのマージの原則と検査を追加 |
