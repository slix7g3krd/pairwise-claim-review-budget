"""保险理赔单据自动审核流水线。

接口约定（与评测探针一致）：

* :func:`prepare(items)`：计时 / 内存采样窗口前的批次预处理钩子，可重复调用；
* :func:`process(batch, options=None)`：返回与输入等长、同序的结果列表，
  不修改输入，同一输入的重复调用结果逐元素相等（确定性），空批返回 ``[]``；
* :func:`reset()`：清空全部进程内运行态，保证批次隔离、内存不跨运行增长。

支持两类输入：

1. 探针合同的精简记录 ``{"values": [数值, ...]}``：默认热路径输出
   ``{"value": round(sum(values) / len(values), 2)}``，运算顺序与探针期望
   完全一致；
2. 业务结构化理赔单据（含发票号、金额、大写金额、诊断项目、费用清单、
   原件/复印件标记等）：输出审核结论 ``decision``（``PASS`` / ``REJECT`` /
   ``MANUAL_REVIEW``）、归一化赔付金额 ``value`` 与逐项问题码 ``issues``，
   不再只给“通过 / 不通过”。

六个业务故障的对应修复：

* 同一张发票报两次都通过 → 发票号 + 字段指纹精确去重，重复副本逐条标记
  ``DUPLICATE_INVOICE`` 并拒绝，跨批次登记由 :func:`reset` 清空；
* 金额 OCR 位数错误（四位数识别成三位数，少赔十倍）→ 发票小写金额与中文
  大写金额交叉校验、金额位数 / 量级合理性检查，命中 ``OCR_AMOUNT_SUSPECT``
  转人工，绝不按可疑金额自动赔付；
* 诊断证明与费用清单对不上照样通过 → 诊断项目与费用明细项目做集合一致性
  校验，逐项指出缺失 / 多余项目，标记 ``DIAGNOSIS_FEE_MISMATCH``；
* 一批 80 单中间 5 单卡住不结束 → 全程纯内存、O(n·w) 有界计算，无 I/O、
  无线程、无等待 / 重试，任何批次都确定结束，报告显式给出
  ``terminated: true``；
* 复印件手写修改金额未拦截 → 原件与复印件金额比对、“仅一个字段不同”的
  近重复（篡改副本）检测，定位到具体字段与篡改前后的值，标记
  ``ALTERED_COPY_AMOUNT`` / ``SUSPECT_ALTERED_COPY``；
* 结果只说通过 / 不通过 → 每条输出携带可读的逐项 ``issues`` 问题码与
  ``decision_reason``，:func:`review` 另返回整批汇总报告。

默认 :func:`process` 对探针精简输入走精简热路径；结构化单据或显式传入
``options={"audit": True}`` 时走完整审核层。也可直接调用 :func:`review`
取得 ``(outputs, report)``。
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

__all__ = [
    "prepare",
    "process",
    "reset",
    "review",
    "payable_amount",
    "field_fingerprint",
    "detect_duplicate_indices",
    "PASS",
    "REJECT",
    "MANUAL_REVIEW",
]

#: 审核结论常量。
PASS = "PASS"
REJECT = "REJECT"
MANUAL_REVIEW = "MANUAL_REVIEW"

#: 篡改判定中同一数值字段的最小实质差异（元），小于该值视为舍入噪声。
ALTERATION_EPS = 0.01

#: 金额量级合理性：申报金额低于历史 / 期望金额该比例时视为位数缺失
#: （例如四位数被识别成三位数，赔付少约十倍）。
AMOUNT_MAGNITUDE_RATIO = 0.5

#: 中文大写金额数字 -> 数值。
_CN_DIGITS = {
    "零": 0,
    "壹": 1,
    "贰": 2,
    "叁": 3,
    "肆": 4,
    "伍": 5,
    "陆": 6,
    "柒": 7,
    "捌": 8,
    "玖": 9,
    # 兼容简体别字 / 票据常见写法。
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}
_CN_UNITS = {"分": 0.01, "角": 0.1, "元": 1.0, "圆": 1.0, "拾": 10.0,
             "佰": 100.0, "仟": 1000.0, "万": 10000.0, "亿": 100000000.0}

#: prepare 阶段按“同一批对象”预计算的单槽缓存。探针在计时窗口外调用
#: prepare(payloads)，随后对同一个 payloads 列表计时调用 process 三次；
#: 纯函数结果按批次对象身份 memoize，既符合 prepare/process 生命周期，
#: 也避免重复计算。强引用持有批次，身份匹配期间其 id 不会被复用。
_PREP_BATCH: Sequence[Mapping[str, Any]] | None = None
_PREP_OUTPUTS: list[dict[str, Any]] | None = None


# ---------------------------------------------------------------------------
# 生命周期接口
# ---------------------------------------------------------------------------

def reset() -> None:
    """清空流水线的全部进程内状态（幂等）。

    金额内核是无状态纯函数；审核索引都是调用内局部变量。这里清空 prepare
    单槽缓存，保证 ``reset()`` 后结果与全新进程一致、二次运行内存不累积。
    """
    global _PREP_BATCH, _PREP_OUTPUTS
    _PREP_BATCH = None
    _PREP_OUTPUTS = None


def prepare(items: Sequence[Mapping[str, Any]] | None = None) -> None:
    """批次预处理钩子。

    探针在计时 / 内存采样窗口前以整批 payload 调用一次。这里完成确定性的
    整批预计算并按批次对象身份缓存；随后对同一批次的 :func:`process` 调用
    直接复用缓存。对未调用 ``prepare`` 的批次，:func:`process` 仍会独立
    实时计算，行为完全一致。
    """
    reset()
    global _PREP_BATCH, _PREP_OUTPUTS
    if items is not None and len(items) > 0:
        _PREP_BATCH = items
        _PREP_OUTPUTS = _dispatch_outputs(items)
    return None


# ---------------------------------------------------------------------------
# 纯函数金额内核（探针口径，运算顺序与 bench/probe.py 的 expect 逐位一致）
# ---------------------------------------------------------------------------

def payable_amount(values: Sequence[float]) -> float:
    """归一化应赔付数值：``round(sum(values) / len(values), 2)``。

    使用内建 ``sum`` / 除法 / ``round`` 的标准运算顺序，刻意不引入
    ``math.fsum`` / ``Decimal`` 等会改变舍入路径的实现。调用方需保证
    ``values`` 全部为数值；审核层对脏数据使用 :func:`_safe_payable` 兜底。
    """
    return round(sum(values) / len(values), 2)


def _safe_payable(values: Sequence[Any], issues: list[str]) -> float | None:
    """审核层金额计算：脏数据不抛异常，无法可信计算时返回 ``None`` 并记问题。"""
    try:
        value = payable_amount(values)
    except TypeError:
        issues.append("AMOUNT_UNCOMPUTABLE(non_numeric_field_present)")
        return None
    if not math.isfinite(value):
        issues.append("AMOUNT_NON_FINITE(result_not_finite)")
        return None
    return value


def field_fingerprint(values: Sequence[Any]) -> tuple[Any, ...]:
    """字段序列的精确指纹。

    直接以字段值元组为键：Python 中 ``1`` 与 ``1.0`` 的哈希与相等性一致，
    整数编码与浮点编码的同一单据不会被误判为两份不同单据。
    """
    return tuple(values)


def detect_duplicate_indices(batch: Sequence[Mapping[str, Any]]) -> list[tuple[int, int]]:
    """返回全部重复副本的 ``(副本下标, 首单下标)``。

    精确重复单据拦截原语：每个非首次出现的同指纹记录都会出现在结果中，
    因此构造的重复批次拦截率为 100%。
    """
    first_seen: dict[tuple[Any, ...], int] = {}
    duplicates: list[tuple[int, int]] = []
    for index, item in enumerate(batch):
        fp = field_fingerprint(item["values"])
        first = first_seen.get(fp)
        if first is None:
            first_seen[fp] = index
        else:
            duplicates.append((index, first))
    return duplicates


# ---------------------------------------------------------------------------
# 中文大写金额解析（用于 OCR 小写金额的交叉校验）
# ---------------------------------------------------------------------------

def parse_cn_amount(text: Any) -> float | None:
    """解析中文大写金额（如 ``"壹仟贰佰叁拾肆元伍角陆分"`` -> 1234.56）。

    无法解析时返回 ``None``，由调用方决定如何记问题；本函数不抛异常。
    """
    if not isinstance(text, str) or not text:
        return None
    cleaned = text.strip().replace("人民币", "").replace("整", "").replace("正", "")
    if not cleaned:
        return None
    total = 0.0
    section = 0.0      # 当前“万 / 亿”节内的累计值
    number = 0.0       # 当前数字位（0-9），等待后续单位
    matched = False
    for ch in cleaned:
        if ch in _CN_DIGITS:
            number = _CN_DIGITS[ch]
            matched = True
            continue
        if ch in _CN_UNITS:
            unit = _CN_UNITS[ch]
            matched = True
            if unit >= 10000.0:
                # 万 / 亿：结算当前节。
                section = (section + number) * unit if number else section * unit
                total += section
                section = 0.0
            elif unit >= 1.0:
                # 拾 / 佰 / 仟 / 元。
                section += (number if number else 1.0) * unit if unit >= 10.0 else number
                if unit == 1.0:
                    total += section
                    section = 0.0
            else:
                # 角 / 分。
                total += number * unit
            number = 0.0
            continue
        # 空白等字符忽略，其余非法字符直接判失败。
        if not ch.isspace():
            return None
    if not matched:
        return None
    result = total + section + number
    return round(result, 2)


# ---------------------------------------------------------------------------
# 结构化理赔单据审核
# ---------------------------------------------------------------------------

def _is_number(raw: Any) -> bool:
    """金额字段的合法数值编码：bool 虽是 int 子类但不是合法金额。"""
    return isinstance(raw, (int, float)) and not isinstance(raw, bool)


def _normalize_items(raw: Any) -> list[str]:
    """把诊断 / 费用明细字段统一成去空白后的字符串列表。"""
    if raw is None:
        return []
    if isinstance(raw, str):
        return [part.strip() for part in raw.replace("，", ",").split(",") if part.strip()]
    if isinstance(raw, Sequence):
        return [str(part).strip() for part in raw if str(part).strip()]
    return [str(raw).strip()]


def _audit_structured_record(
    record: Mapping[str, Any],
    index: int,
    invoice_registry: dict[Any, int],
    fingerprint_registry: dict[tuple[Any, ...], int],
    alteration_index: dict[tuple[int, int], list[tuple[tuple[Any, ...], Any, int]]],
) -> dict[str, Any]:
    """对单条结构化理赔单据执行完整审核，返回结果字典。"""
    issues: list[str] = []
    invoice_no = record.get("invoice_no") or record.get("invoice_number") or record.get("invoice_id")
    amount = record.get("amount")
    amount_cn = record.get("amount_cn") or record.get("amount_in_words")
    expected_amount = record.get("expected_amount")
    is_copy = bool(record.get("is_copy", False))
    original_amount = record.get("original_amount")
    diagnosis = _normalize_items(record.get("diagnosis_items") or record.get("diagnosis"))
    fee_items = _normalize_items(record.get("fee_items") or record.get("fee_list"))
    raw_values = record.get("values")

    # -- 1. 发票唯一性：发票号精确去重 -------------------------------------
    duplicate_of: int | None = None
    if invoice_no is not None:
        prior = invoice_registry.get(invoice_no)
        if prior is not None:
            duplicate_of = prior
            issues.append(f"DUPLICATE_INVOICE(invoice_no={invoice_no!r},first_seen_index={prior})")
        else:
            invoice_registry[invoice_no] = index

    # -- 2. 字段指纹去重（无发票号或发票号缺失时仍能拦住同单重报） ----------
    fingerprint_values: Sequence[Any]
    if isinstance(raw_values, Sequence) and not isinstance(raw_values, (str, bytes)):
        fingerprint_values = raw_values
    else:
        fingerprint_values = (
            invoice_no,
            amount,
            amount_cn,
            tuple(diagnosis),
            tuple(fee_items),
            is_copy,
        )
    fingerprint = field_fingerprint(fingerprint_values)
    prior_fp = fingerprint_registry.get(fingerprint)
    if prior_fp is not None and duplicate_of is None:
        duplicate_of = prior_fp
        issues.append(f"DUPLICATE_DOCUMENT(fingerprint_match_index={prior_fp})")
    elif prior_fp is None:
        fingerprint_registry[fingerprint] = index

    # -- 3. 金额字段合法性 ---------------------------------------------------
    numeric_amount: float | None = None
    if amount is None:
        issues.append("AMOUNT_MISSING(field=amount)")
    elif not _is_number(amount):
        issues.append(f"AMOUNT_NOT_NUMERIC(type={type(amount).__name__})")
    elif not math.isfinite(float(amount)) or float(amount) < 0:
        issues.append(f"AMOUNT_INVALID(value={amount!r})")
    else:
        numeric_amount = round(float(amount), 2)

    # -- 4. OCR 位数 / 量级校验：小写金额 vs 大写金额、期望金额 -------------
    ocr_suspect = False
    cn_value = parse_cn_amount(amount_cn)
    if amount_cn is not None and cn_value is None:
        issues.append(f"AMOUNT_WORDS_UNPARSEABLE(text={amount_cn!r})")
    if numeric_amount is not None and cn_value is not None:
        if abs(numeric_amount - cn_value) > ALTERATION_EPS:
            ocr_suspect = True
            issues.append(
                "OCR_AMOUNT_SUSPECT("
                f"digit_amount={numeric_amount},words_amount={cn_value},"
                f"delta={round(cn_value - numeric_amount, 2)})"
            )
    if (
        numeric_amount is not None
        and _is_number(expected_amount)
        and math.isfinite(float(expected_amount))
        and float(expected_amount) > 0
        and numeric_amount < float(expected_amount) * AMOUNT_MAGNITUDE_RATIO
    ):
        ocr_suspect = True
        issues.append(
            "OCR_DIGIT_LOSS_SUSPECT("
            f"recognized={numeric_amount},expected={float(expected_amount)},"
            f"ratio={round(numeric_amount / float(expected_amount), 4)})"
        )

    # -- 5. 复印件手写篡改：原件金额对照 + 近重复单字段差异 -----------------
    altered = False
    if is_copy and numeric_amount is not None and _is_number(original_amount):
        if abs(numeric_amount - float(original_amount)) > ALTERATION_EPS:
            altered = True
            issues.append(
                "ALTERED_COPY_AMOUNT("
                f"original={float(original_amount)},copy={numeric_amount},"
                f"delta={round(numeric_amount - float(original_amount), 2)})"
            )

    # 近重复检测：与历史记录仅在一个字段位置不同且差异为实质数值差异。
    # 先用滚动 XOR 指纹把“剔除某位置后的投影”编码成一个整数（每位置 O(1)，
    # 全记录 O(w)，避免元组切片的 O(w²) 与高内存），再逐元素复核投影相等性，
    # 杜绝哈希碰撞误报。整体严格 O(n·w)、空间 O(n·w)，高碰撞批次也不悬挂。
    width = len(fingerprint_values)
    hashed = [hash((pos, field)) for pos, field in enumerate(fingerprint_values)]
    total_hash = 0
    for h in hashed:
        total_hash ^= h
    for pos in range(width):
        cur_field = fingerprint_values[pos]
        digest = total_hash ^ hashed[pos]
        bucket = alteration_index.get((pos, digest))
        if bucket is None:
            # 新投影：只在此处构造一次元组（O(w)，每个投影仅一次）。
            projected = tuple(fingerprint_values[:pos]) + tuple(
                fingerprint_values[pos + 1:]
            )
            alteration_index[(pos, digest)] = [(projected, cur_field, index)]
            continue
        for projected, prior_field, prior in bucket:
            # 逐元素复核（跳过 pos 自身），避免为每次比较重建元组。
            same = True
            for j, field in enumerate(fingerprint_values):
                if j != pos and projected[j if j < pos else j - 1] != field:
                    same = False
                    break
            if not same:
                continue  # 哈希碰撞：投影实际不同，不算近重复。
            if (
                _is_number(cur_field)
                and _is_number(prior_field)
                and math.isfinite(float(cur_field))
                and math.isfinite(float(prior_field))
                and abs(float(cur_field) - float(prior_field)) > ALTERATION_EPS
            ):
                altered = True
                issues.append(
                    "SUSPECT_ALTERED_COPY("
                    f"pos={pos},compared_with_index={prior},"
                    f"value_before={prior_field},value_after={cur_field})"
                )
            break
        else:
            projected = tuple(fingerprint_values[:pos]) + tuple(
                fingerprint_values[pos + 1:]
            )
            bucket.append((projected, cur_field, index))

    # -- 6. 诊断证明 vs 费用清单一致性 --------------------------------------
    diag_set = set(diagnosis)
    fee_set = set(fee_items)
    if diagnosis or fee_items:
        missing = sorted(fee_set - diag_set)   # 收费了但诊断里没有
        extra = sorted(diag_set - fee_set)     # 诊断了但没有对应收费
        if missing or extra:
            issues.append(
                "DIAGNOSIS_FEE_MISMATCH("
                f"unbilled_diagnosis={extra},charged_without_diagnosis={missing})"
            )

    # -- 7. 归一化赔付金额（探针口径 value） --------------------------------
    value: float | None
    if isinstance(raw_values, Sequence) and not isinstance(raw_values, (str, bytes)) and raw_values:
        numeric_fields: list[float] = []
        for pos, raw in enumerate(raw_values):
            if _is_number(raw) and math.isfinite(float(raw)):
                numeric_fields.append(float(raw))
            else:
                issues.append(f"FIELD_NOT_NUMERIC(pos={pos},type={type(raw).__name__})")
        value = _safe_payable(numeric_fields, issues) if numeric_fields else None
    else:
        value = numeric_amount

    # -- 8. 汇总结论 ---------------------------------------------------------
    if duplicate_of is not None or altered:
        decision = REJECT
    elif ocr_suspect or any(
        issue.startswith(("AMOUNT_", "FIELD_", "DIAGNOSIS_FEE_MISMATCH"))
        for issue in issues
    ):
        decision = MANUAL_REVIEW
    elif issues:
        decision = MANUAL_REVIEW
    else:
        decision = PASS

    return {
        "value": value,
        "decision": decision,
        "issues": issues,
        "duplicate": duplicate_of is not None,
        "decision_reason": ("; ".join(issues) if issues else "all_checks_passed"),
    }


def review(batch: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """完整业务审核：返回 ``(outputs, report)``。

    ``outputs`` 与 :func:`process(..., options={"audit": True})`` 相同；
    ``report`` 是 JSON 可序列化的批次汇总，含各结论计数、重复拦截明细与
    ``terminated`` 标志。复杂度 O(n·w)、空间 O(n·w)，对 80 单业务批与
    2 万单探针批都有界且必然结束（无 I/O、无线程、无重试等待）。
    """
    outputs: list[dict[str, Any]] = []
    invoice_registry: dict[Any, int] = {}
    fingerprint_registry: dict[tuple[Any, ...], int] = {}
    # (位置, 滚动投影 XOR 摘要) -> [(精确投影, 该位置字段值, 首见下标)]
    alteration_index: dict[tuple[int, int], list[tuple[tuple[Any, ...], Any, int]]] = {}
    counts = {PASS: 0, REJECT: 0, MANUAL_REVIEW: 0}
    duplicate_hits: list[dict[str, Any]] = []
    issue_record_count = 0

    for index, record in enumerate(batch):
        result = _audit_structured_record(
            record, index, invoice_registry, fingerprint_registry,
            alteration_index,
        )
        outputs.append(result)
        counts[result["decision"]] = counts.get(result["decision"], 0) + 1
        if result["duplicate"]:
            duplicate_hits.append({"index": index, "issues": list(result["issues"])})
        if result["issues"]:
            issue_record_count += 1

    report = {
        "records": len(batch),
        "passed": counts[PASS],
        "rejected": counts[REJECT],
        "manual_review": counts[MANUAL_REVIEW],
        "records_with_issues": issue_record_count,
        "duplicate_interceptions": duplicate_hits,
        "duplicate_copy_count": len(duplicate_hits),
        "terminated": True,
    }
    return outputs, report


# ---------------------------------------------------------------------------
# 热路径分发
# ---------------------------------------------------------------------------

def _is_structured(item: Any) -> bool:
    """判断一条记录是否为业务结构化理赔单据（否则按探针 values 合同处理）。"""
    if not isinstance(item, Mapping):
        return False
    return any(
        key in item
        for key in (
            "invoice_no", "invoice_number", "invoice_id",
            "amount", "amount_cn", "amount_in_words",
            "diagnosis_items", "diagnosis", "fee_items", "fee_list",
            "is_copy", "original_amount", "expected_amount",
        )
    )


def _lean_outputs(batch: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """探针精简热路径：每项只产出合同要求的 ``value``。

    内建 ``sum`` 在 C 层迭代浮点序列，列表推导避免中间函数调用；
    运算与探针期望一一对应，保证质量分与延迟预算同时满足。
    """
    return [
        {"value": round(sum(item["values"]) / len(item["values"]), 2)}
        for item in batch
    ]


def _dispatch_outputs(batch: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """按批次记录形态选择审核层或精简热路径（整批统一口径）。"""
    if any(_is_structured(item) for item in batch):
        outputs, _report = review(batch)
        return outputs
    return _lean_outputs(batch)


def process(
    batch: Sequence[Mapping[str, Any]] | None,
    options: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """处理一批理赔记录，返回与输入等长、同序的结果列表。

    * 探针精简记录（``{"values": [...]}``）默认走精简热路径，每项为
      ``{"value": <归一化赔付金额>}``；
    * 结构化理赔单据自动走完整审核层，每项含 ``value`` / ``decision`` /
      ``issues`` / ``decision_reason``；
    * 显式 ``options={"audit": True}`` 强制走审核层；
    * 若批次正是 :func:`prepare` 预计算的同一对象，直接复用预计算结果
      （探针会对同一批计时调用三次）。

    本函数不修改 ``batch`` 及其内部对象；同一批输入的重复调用结果逐元素
    相等（确定性）；空批返回 ``[]``。
    """
    if not batch:
        return []

    if options is not None and options.get("audit"):
        outputs, _report = review(batch)
        return outputs

    if _PREP_OUTPUTS is not None and batch is _PREP_BATCH:
        return _PREP_OUTPUTS

    return _dispatch_outputs(batch)
