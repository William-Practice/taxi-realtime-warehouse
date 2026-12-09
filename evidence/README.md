# evidence

- `benchmark_20261209_224038.json` —— 当前正文引用的那一轮（DWD 分层 + 1 分钟窗口；TPS 200；180 s）。
  口径与解读见 `../docs/benchmark.md`。
- `raw_runs/superseded/` —— 两次被替换的中间结果，保留只为说明改造过程，不要引用：
  1. `benchmark_20261209_222637.json`：probe 作业因 slot 不足未运行（`probe_rows=0`），ingest 延迟为空。
  2. `benchmark_20261209_223331.json`：ADS 仍在 lookup-join-后接窗口 的版本，窗口按 checkpoint 持续 upsert，
     新鲜度出现负值，口径不可用。

所有文件都是 `scripts/benchmark.py` 的原始输出，未手工修改。
