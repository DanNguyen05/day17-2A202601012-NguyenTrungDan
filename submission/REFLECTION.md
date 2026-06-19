# Reflection — Day 17 (≤ 200 words)

Answer briefly, in your own words. This is graded on reasoning, not length.

1. **The flywheel.** Day 13 emitted agent traces; today you turned them into an
   eval set and DPO pairs that Day 22 will train on. Which step in
   `traces → Bronze → datasets` would break most silently in production if you
   got it wrong — and how would you detect it?

2. **Decontamination.** Your run dropped 2 of 3 preference pairs because their
   prompts were in the eval set. What concretely goes wrong if you *skip* this
   step and train on those pairs? How would the lie show up in your metrics?

3. **Point-in-time.** The naive join leaked a future `lifetime_spend` into the
   training row. Describe one feature in a system you know that would be
   dangerous to join without an `ASOF`/point-in-time guard.

4. **Graph vs vector.** From `kg_demo.py`, name one question the knowledge graph
   answers well that flat chunk retrieval (`embed.py`) would struggle with, and
   one where the graph is overkill.

_Write your answers below._

1. The quietest failure would be trace flattening into Bronze. If parent/child
spans or `gen_ai.*` fields are dropped, the pipeline still runs but summaries,
cost, outcomes, and dataset curation become wrong. I would detect it with span
count checks per trace, required-column checks, and alerts when error/success
rates shift unexpectedly.

2. If decontamination is skipped, the model trains on prompts that are also in
the eval set. It can memorize the benchmark instead of improving general
behavior. Metrics would look too good on eval while performance on new prompts
or paraphrases stays weak.

3. In an ecommerce system, `lifetime_spend` is dangerous without point-in-time
joining. When predicting whether a user will buy today, using spend calculated
after that day leaks future purchases into training.

4. The graph answers "Where does a widget ship from?" well because it connects
`widget -> accessory -> Hanoi` across separate facts. Vector retrieval is enough
for a simple one-hop question like "What is the gadget warranty?", where one
chunk already contains the answer.
