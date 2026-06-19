# Bonus Design: Vietnamese Customer-Support Agent Data Flywheel

## Problem

I would build a data pipeline for a Vietnamese ecommerce customer-support agent.
The product team wants the agent to answer questions about returns, warranty,
delivery status, payment failures, and store policies. The hard part is not the
chat UI. The hard part is making the data trustworthy enough that the agent can
be improved from production traffic without poisoning its own evaluation set.

The users are Vietnamese customers and support agents. The data sources are messy:
chat transcripts from Zalo/Facebook/web chat, order events from the backend,
policy documents in Vietnamese, product catalog tables, support-agent overrides,
and user feedback such as thumbs up/down or escalation to a human. Some messages
have missing accents, slang, screenshots, copied order IDs, or mixed Vietnamese
and English. The pipeline must support daily batch analytics and near-real-time
signals for urgent failures, but it should stay cheap enough for a small team.

## Architecture Sketch

```text
Zalo/Facebook/Web chat
        |
        v
Bronze conversations + agent traces  -----> quarantine / PII redaction alerts
        |
        v
Silver normalized turns: user_id, order_id, intent, answer, outcome, timestamp
        |
        +-----> Eval holdout set --------------+
        |                                      |
        +-----> DPO/SFT pairs + decontam ------+--> model training / regression eval
        |
        +-----> Gold dashboards: containment, escalation, latency, policy gaps

Policy PDFs + catalog tables
        |
        +-----> chunk + embedding store for direct lookup
        |
        +-----> triples + knowledge graph for policy/product/order relations

Order/event feature history
        |
        +-----> point-in-time features for train and serve
```

## 1. Sources And Shape

Decision: store the raw chat turns and traces append-only in Bronze before doing
any cleaning.

The tradeoff is storage cost versus rebuildability. Keeping every raw event costs
more than only saving cleaned rows, but customer-support data changes meaning
over time. A policy answer that was correct last month may be wrong today. If we
only keep the cleaned output, we cannot re-run extraction when the schema,
Vietnamese normalization, or PII redaction improves. Bronze should therefore keep
the original message, channel, timestamps, agent trace, retrieved docs, model
name, and tool calls. Silver can normalize accents, map channel-specific fields,
extract order IDs, and attach validation errors.

The main validation contract is not just column types. It includes business
rules: every answer tied to an order must have an order timestamp, every refund
answer must cite a policy version, and every trace must have one root span. Bad
records go to quarantine, not straight into training.

## 2. Batch Or Streaming

Decision: use a hybrid pipeline: streaming for operational alerts, batch for
training datasets.

The tradeoff is freshness versus complexity. A pure streaming pipeline would make
every downstream dataset fresh within seconds, but it is harder to backfill,
debug, and decontaminate. A pure nightly batch pipeline is cheaper and simpler,
but it detects serious answer failures too late. I would stream only the small
set of operational metrics: spike in escalations, refusal rate, tool errors, and
policy-not-found traces. Dataset curation can run daily because DPO/SFT training
does not need second-level freshness.

This matches the lab pattern: streaming teaches idempotency, while the flywheel
dataset remains curated and reproducible.

## 3. Contracts And Quality Gates

Decision: validate before a row can become Silver or training data.

The tradeoff is strictness versus coverage. If the schema is too strict, many
real Vietnamese messages get quarantined and the model misses valuable examples.
If it is too loose, malformed rows silently poison metrics and training. I would
use tiered gates. Hard failures include missing timestamp, empty user message,
invalid trace tree, impossible order status, and unredacted phone numbers. Soft
warnings include missing accents, unknown slang, or unsupported channel metadata.

A quarantine spike should alert the data owner because it usually means upstream
drift: a new chat channel field, a changed order-event schema, or a new agent
tool. The quarantine table should include the failed rule, raw payload pointer,
and a sample for debugging.

## 4. Train/Serve Parity

Decision: all user/order features used for model training must be point-in-time.

The tradeoff is implementation effort versus honest offline metrics. Customer
support has many tempting leaky features: final refund result, eventual delivery
status, later chargeback label, or whether a user escalated after the answer. If
we join those as "latest value", the model learns the future. Offline eval looks
excellent, but production has no access to that information at answer time.

The pipeline should store feature history with `valid_from` timestamps and use an
ASOF join for training examples. For example, when training an answer generated
at 10:00, the model can see the order status known at 10:00, not a refund
approval recorded at 15:00.

## 5. RAG Versus Knowledge Graph

Decision: use vector retrieval for direct policy lookup and a knowledge graph for
multi-hop policy/order/product reasoning.

The tradeoff is recall and cost. Vector retrieval is cheap and flexible for
questions like "How many days do I have to return a widget?" A graph is overkill
there. But graph structure is valuable for questions that require joining facts:
"This order contains an opened industrial-part shipped from Hai Phong; is it
returnable under the current policy?" That question crosses product category,
warehouse, opened status, and policy version. Flat chunks may retrieve only half
the chain. A graph can represent product -> category -> policy -> exception and
make the relation explicit.

Because Vietnamese policy documents often use varied terms for the same entity,
entity resolution is critical. "phu kien", "phụ kiện", and "accessory" should
collapse to one node where appropriate.

## 6. Flywheel And Decontamination

Decision: production traces feed both eval and training, but eval prompts are
held out and decontaminated from DPO/SFT pairs.

The tradeoff is dataset size versus honest evaluation. In early production, the
team may have only a few hundred high-quality turns. It is tempting to train on
everything. That makes the eval set lie. The agent can memorize common prompts,
and the dashboard reports improvement even when new customer questions still
fail. I would reserve a stable golden set by intent, language style, and policy
area, then remove exact and fuzzy overlaps from training. Fuzzy decontamination
should catch paraphrases using n-gram overlap and embedding similarity.

## Rejected Alternative

I reject a design that stores only final chat transcripts and ignores traces.
The transcript tells us what the user saw, but not why the agent failed. Without
spans, we cannot separate retrieval failures, tool errors, hallucinations, model
latency, or policy gaps. The team would tune prompts blindly. Trace-level Bronze
data is more verbose, but it gives the pipeline the evidence needed to create
eval sets, DPO pairs, and operational alerts.

## Vietnam-Specific Considerations

Vietnamese data needs accent normalization without destroying meaning. The same
customer may type "doi tra", "đổi trả", or "return". The pipeline should store
both raw and normalized text. PII handling matters because chat logs often
contain phone numbers, addresses, order IDs, and bank-transfer screenshots.
Before any trace becomes training data, the pipeline should redact sensitive
fields and keep a deletion path for customer-data requests. Cost also matters:
batching embeddings, using deterministic document hashes, and re-embedding only
changed chunks can cut most of the monthly spend without lowering answer quality.
