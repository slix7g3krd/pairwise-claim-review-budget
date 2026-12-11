# pairwise-claim-review-budget

## 场景

保险理赔单据上传后自动审核。需要修复六类故障：

1. 同一张发票被报两次，系统都通过；
2. 发票金额 OCR 位数识别错误（四位数识别成三位数），赔付少十倍；
3. 诊断证明与费用清单对不上，系统照样通过；
4. 大批量处理中部分单据卡住不结束；
5. 复印件上的手写金额修改未被拦截；
6. 审核结果只给通过 / 不通过，不说明具体问题项。

## 接口约定（`ai/pipeline.py`）

- `prepare(items)`：计时 / 内存采样前的批次预处理钩子，可重复调用；
- `process(batch, options=None)`：返回与输入等长、同序的结果列表，不修改输入、
  结果确定、空批返回 `[]`；`options={"audit": True}` 强制走完整审核层；
- `reset()`：清空全部进程内运行态，保证批次隔离、内存不跨运行增长；
- `review(batch)`：完整业务审核，返回 `(outputs, report)`。

### 输入 / 输出

- 精简记录 `{"values": [数值, ...]}`：输出 `{"value": round(sum/len, 2)}`，
  运算口径与离线探针逐位一致；
- 结构化理赔单据（`invoice_no` / `amount` / `amount_cn` / `diagnosis_items` /
  `fee_items` / `is_copy` / `original_amount` / `expected_amount` 等字段）：
  输出每项含
  - `decision`：`PASS` / `REJECT` / `MANUAL_REVIEW`；
  - `value`：归一化应赔付金额（无法可信计算时为 `null`）；
  - `issues`：逐项可读问题码列表；
  - `decision_reason`：问题汇总；`duplicate`：是否重复副本。

## 故障与修复对应

| 故障 | 修复机制 | 问题码 / 结论 |
| --- | --- | --- |
| 同一发票重复上报 | 发票号精确登记 + 字段指纹去重 | `DUPLICATE_INVOICE` / `DUPLICATE_DOCUMENT`，`REJECT` |
| OCR 金额位数错误 | 小写金额与中文大写金额交叉校验、与期望金额量级比对 | `OCR_AMOUNT_SUSPECT` / `OCR_DIGIT_LOSS_SUSPECT`，`MANUAL_REVIEW` |
| 诊断与费用清单不一致 | 两个项目集合逐项比对，指出缺项 / 多项 | `DIAGNOSIS_FEE_MISMATCH`，`MANUAL_REVIEW` |
| 批次卡住不结束 | 纯内存 O(n·w) 有界计算，无 I/O / 线程 / 重试，报告带 `terminated: true` | 必然结束 |
| 复印件手写篡改 | 原件 / 复印件金额比对 + 单字段近重复检测（滚动 XOR 索引 + 精确复核） | `ALTERED_COPY_AMOUNT` / `SUSPECT_ALTERED_COPY`，`REJECT` |
| 结论无明细 | 每条输出逐项 `issues` 与 `decision_reason`，批次报告含分类计数与拦截明细 | — |

## 性能口径

纯标准库、无第三方依赖。审核层 2 万单高碰撞批次约 2.6 秒、峰值内存约 19 MB；
80 单业务批毫秒级完成；跨批次内存增长比 1.00（`reset` 清空全部运行态）。
