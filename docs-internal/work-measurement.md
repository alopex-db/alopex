# 作業単位の計測

`scripts/ci/measure_work.py` で実行コマンドを包み、出力 JSON を
`prepare_work_body.py --measurement` に渡す。work_id・attempt_id・agent_id が
一致した場合だけ時刻と取得済みの値を取り込む。PR 作成後は本文を読み戻す。

例（識別子とコマンドは実際の作業のものを指定）。

```text
python scripts/ci/measure_work.py --output measurement.json --work-id ID --attempt-id ID --agent-id ID -- COMMAND
python scripts/ci/prepare_work_body.py --body body.md --record record.json --measurement measurement.json --output pr-body.md
```

実行環境が提供する場合、同じ識別子を含む JSON を `--usage-json` と
`--events-json` に指定する。費用は通貨コードが必要。取得できない値は省略する。
コマンド開始失敗も終了コード127と経過時間を記録する。実行時間は PR の経過時間とは異なる。
秘密や会話本文は公開しない。
