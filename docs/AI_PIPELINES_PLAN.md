# Unstructured Data to AI Models: Learning Plan

> **Status: proposed plan, 2026-12-25. Nothing here is built.** It turns
> [AI_PIPELINES_PROPOSAL.md](AI_PIPELINES_PROPOSAL.md) into stages, each built around one worked example. The proposal holds the
> reasoning behind each feature; this document holds the order, the examples and the value. ROADMAP.md, Phase 5, tracks it.

## 1. How this plan works

Each stage is **one example, one idea to learn, one capability to build**. The example comes first: we build the pipeline as a
team normally would, break it in a way teams really do, watch Invaract miss it, then build what catches it.

At the end of each stage we stop and choose: carry on, bring an idea forward from the backlog (section 5), or stop there.
Every stage leaves something useful by itself.

**Four terms used throughout:**

- **Chunk**: a passage cut from a document, a few hundred words at most. AI search finds chunks, not documents.
- **Embedding** (or **vector**): a list of numbers standing for a chunk's meaning. Similar meanings give nearby vectors.
- **Vector space**: the numbering a particular model uses. Vectors from two models cannot be compared, even at the same size.
- **Index**: the searchable table of chunks and vectors. An assistant finds the best chunks in it and gives them to a
  language model to answer from. This is called retrieval-augmented generation, or RAG.

## 2. The examples

| | Example | Why this one | The failure it teaches |
|---|---|---|---|
| **A** | **Ask our docs.** An assistant over Invaract's own user documentation | Real pages, free to use, already here, and we know the right answers | Content goes missing and nobody is told |
| **B** | **Staff handbook.** Policies everyone may read, beside some only HR may | The most common reason a company's AI project is stopped | Restricted text reaches the wrong reader, or another company |
| **C** | **Invoices to a table.** A model reads PDFs and fills in supplier, date and total | Probably the widest business use, and the output is an ordinary table, which Invaract already checks | A made-up number that looks right |
| **D** | **Ask our docs, a month later.** Example A replayed over this repository's Git history | Real edits, renames and deletions, at no cost | The index drifts away from its source |

B and C use invented documents, so nothing private is involved. A and D use the real thing.

## 3. What example A has already taught us

I built example A as a throwaway script before writing this plan: 66 pages (890,000 characters), 1,205 chunks, a real and
widely used embedding model (all-MiniLM-L6-v2), and 24 questions written beforehand, each with the page that answers it.
The score is how many questions have the right page among the first five chunks found.

| Condition | Score of 24 |
|---|---|
| Everything correct | 18 |
| A third of the pages missing | 14.7 |
| Half the **documents** embedded with another model | 12.2 |
| Half the **chunks** embedded with another model, spread across all pages | **17.9** |
| Questions embedded with another model than the index | 1.2 (chance is 1.9) |

"Another model" is simulated by rotating the vectors at random; the figures are averages over 10 to 20 draws. With so few
questions, treat them as showing direction, not size.

**Four lessons, each of which changed the plan:**

1. **Badly embedded text does not return wrong answers. It disappears.** Whichever way it was mixed, the re-embedded half
   supplied none of the results, and half of the right chunks were lost.
2. **A quality test can miss it.** In the fourth row half the index is dead and the score has not moved, because each page still
   has some good chunks. So checking how the index was built cannot be replaced by testing its answers. Both are needed.
3. **The model's name is not enough.** The same model file with a different *pooling* setting (how word-level numbers are combined
   into one vector) gave vectors of the same size that were only 0.41 similar for identical text, where 1.0 is the same. Half
   the documents built that way scored 12.8. The name in the contract would have been right.
4. **Defaults lose text.** The model's published tokenizer file stops at 128 tokens (roughly, word pieces). With ordinary
   1,000-character chunks, 84% were cut and 44% of all tokens never read, without any message. The score fell only from 18 to 17.

**And the rule at the centre of the plan is workable.** Of five chunkers from LangChain and LlamaIndex, four always produced an
exact piece of the page. The fifth (LangChain's Markdown header splitter) changed only white space, which it did in 77% of
its chunks.

## 4. The stages

### Stage 0. See it fail, and stop misleading people

- **Learn:** what each step of an AI data pipeline does, and what "the job succeeded" does not tell you.
- **Example A**, kept in the repository as a runnable job with its set of deliberate faults. It downloads one public model.
- **Build:** the four fixes in the proposal's section 3: warn when a declared vector size is ignored, reject a text-length rule on a
  vector column, teach `invaract-lint` the AI libraries, and say in the user docs what is not covered.
- **Value:** nobody is told a vector is checked when it is not. Every later stage has a test to beat.
- **Done when:** the example runs in CI and records which faults are published today.
- **Needs first:** the Python package's first release on PyPI, still open in ROADMAP.md. It does not block building, but without it
  nobody outside this repository can use any of this.

### Stage 1. A vector is a type, and every run leaves a record

- **Learn:** vector spaces, and why a change of model is a breaking change.
- **Example A**, with a wrong size, broken vectors, and a search service set up for another model.
- **Build:**
  - `type: vector` with ODCS 3.2's options, checked on every write;
  - the vector space as part of the type: model, version **and settings** (pooling, normalising, maximum length);
  - the contract comparison and cross-contract lint flag a change or mismatch of space;
  - dry run drafts the vector field, so nobody writes it by hand;
  - **the first run record**: counts in and out, what was checked, and what was only declared.
- **Value:** for the platform team, a broken index is never published. For the search team, a mismatch with the index is found in
  review, not by users. For everyone, a page that says what was built.
- **Done when:** the five vector faults are refused in example A, and a search-side contract naming another space fails the lint.
- **Does not yet catch:** a job that uses another model than it declares. That is stage 4.

### Stage 2. Nothing goes missing, and labels travel

- **Learn:** provenance: being able to say where every piece of an index came from.
- **Example A** with pages dropped and text lost, then **example B** with the HR-only label.
- **Build:** the rules of the proposal's section 4.2:

```yaml
rules:
  - { type: account_for_every, source: pages, key: page_id, in: [chunks, rejects], maxRejected: 2% }
  - { type: span_of, output: chunks, source: pages, key: page_id, match: whitespace, maxUncovered: 1% }
  - { type: carry, output: chunks, source: pages, key: page_id, columns: [access] }
  - { type: unique_key, output: chunks, columns: [chunk_id] }
```

  - `match: exact` or `whitespace`, as the chunker test showed is needed;
  - each rule states its **scope**: everything in the source, or only what this run read (see review finding 1);
  - refusals name document ids and positions, never the text.
- **Value:** for users, answers with a citation that can be checked. For the owner, "all 1,204 files are accounted for, and here
  are the 15 that failed and why". For security, no chunk without its access label.
- **Done when:** all ten faults of the proposal's section 3 are refused; memory stays bounded on a source larger than memory.
- **Useful beyond AI:** "every input row is accounted for" and "this column is unchanged" suit any Python job.

### Stage 3. Show me where that number came from

- **Learn:** using a language model to turn documents into tables, and what can and cannot be checked about its output.
- **Example C.** The job asks the model for each value *and* the words it read it from.
- **Build:** mostly stage 2's `span_of`, applied to the quoted words: a quote that is not in the invoice refuses the run, or sends
  that invoice to the rejects table. Existing constraints check the rest (a total is positive, a currency is on the list).
- **Value:** for finance, each number links to its place on the page. For the data team, AI output is held to the same contract as
  any other table.
- **Done when:** an invented quote is refused; a scanned page with no text is rejected with a reason, not returned as an empty row.
- **Be clear about the limit:** this proves the words are on the page, not that the model read them correctly. It can quote the
  subtotal and call it the total.

### Stage 4. Know which model ran, and where the text went

- **Learn:** hosted and local models, and why embedding a document can mean sending it to another company.
- **Example B**, with HR-only text heading for an outside service, and **example A** with the model swapped but not declared.
- **Build:** models declared in the contract and called by name; policy over where text may be sent; input too long for the model
  reported; known-answer tests; the run record grades each fact as checked, observed, sampled or declared.
- **Value:** for security and legal, "nothing restricted left the company" becomes a rule that stops the run. For engineers, the
  last of the 11 faults is caught.
- **Done when:** a swapped model and changed settings are both refused; restricted text cannot go through Invaract to an
  unapproved service; a call made around Invaract is reported by the lint and by strict mode.
- **Largest risk in the plan.** It is the only stage where Invaract makes calls on a job's behalf. Prototype it, then decide.

### Stage 5. Keep it true

- **Learn:** why keeping an index right is harder than building it.
- **Example D:** a month of real commits, replayed.
- **Build:** replace only the changed documents; refuse chunks whose document no longer exists; mark each chunk with the steps
  that made it, so mixed versions are found and the cost of a change is known beforehand.
- **Value:** lower embedding cost, a dated statement that a removed document has left the table, and no guessing about rebuilds.
- **Done when:** after replaying the history, the updated index holds the same chunks as one built from scratch.

## 5. Opportunities to slot in

Not scheduled. At the end of each stage we check this list, and bring one forward if its signal has appeared.

| Opportunity | What someone gains | Fits after | Bring it forward when |
|---|---|---|---|
| **Hold back an index that scores worse** on the team's own questions | Quality regressions stopped before release | Stage 1 | Someone already has a question set |
| **Label AI-written text** apart from source text | Readers can tell a summary from the original | Stage 2 | A pipeline stores model-written summaries |
| **Label untrusted sources**, so planted instructions can be treated with care | A safer assistant over outside content | Stage 2 | An index takes in web pages or email |
| **Training sets:** licences carried, no overlap of training and test data | Honest test scores; a defensible data trail | Stage 2 | Someone is fine-tuning a model |
| **Sorting support tickets** with a model | Every ticket labelled, from a fixed list | Stage 3 | A simpler first example than invoices is wanted |
| **Spark proof that a label is carried** | True for every run, not only this one | Stage 2 | Users embed in Spark |
| **Load a vector database directly** | One fewer unchecked step | Stage 5 | Users name one or two they use |
| **Answer "may I use this index?"** for an AI agent | Agents choose data by contract | Stage 4 | Contracts for several indexes exist |

## 6. Review as a senior AI and data engineer

I reviewed my first draft against how these systems behave in production. This is a self-review: a second opinion from someone
running such a pipeline would still be worth having before stage 2.

**Verdict: a sound foundation after the changes below.** The order is right because each stage relies only on earlier ones, the
exact checks come before the uncertain ones, and stages 0 to 2 are worth having even if the rest is never built.

| # | Finding | What changed |
|---|---|---|
| 1 | **"Everything accounted for" means two things.** Most live pipelines process only new files, so comparing with the whole source would refuse every normal run | Rules state their scope from stage 2, not stage 5 |
| 2 | **Self-documentation came too late.** It was half of the original request and arrived in stage 4 | A basic run record in stage 1, growing with each stage |
| 3 | **It covered only search.** Extracting tables from documents is at least as common and closer to what Invaract does now | Stage 3 and example C, reusing stage 2's rule |
| 4 | **A model's name does not identify a vector space** (section 3, lesson 3). ODCS has fields for name and version only | Settings are part of the space from stage 1 |
| 5 | **A quality gate looked like a substitute for the checks.** The test showed it can miss a half-dead index | Kept in the backlog, as an addition |
| 6 | **Exact matching would reject a popular chunker** | `match: whitespace` |
| 7 | **A label is only right on the day it is copied.** If access is removed at the source tomorrow, the index does not know | The run record dates it, and stage 5 refreshes it. Live access checks remain the search service's job |
| 8 | **Rejects can become a hiding place.** A generous `maxRejected` makes loss look approved | The record always shows the count and reasons, and an organizational policy can cap it |
| 9 | **Real sources do not fit in memory** | Bounded memory is part of stage 2's "done when" |
| 10 | **Nobody can install the package yet** | Named as a dependency in stage 0 |

**Risks I accept, and would watch:**

- **It asks for a code change.** Checks apply only to what goes through `invaract.read` and `invaract.write`. A platform can still
  supply the contract, and so the rules, from outside the job.
- **Parsed text has to be kept** for stage 2's rules. That is more storage, and one more place holding sensitive text.
- **Large jobs spread across machines** (Ray, Spark) are not covered by stages 1 to 5.
- **Drift towards a general data quality tool.** `unique_key` is close to the line. New rules should be about where data came from,
  not what values look like.

**When to stop:** if stage 2's rules cannot run on example A without changing how a normal chunker is used, or if a real team says
keeping parsed text is unacceptable, rethink before stage 3.

## 7. What was not tested

- Stages 2 to 5 beyond the chunker test. No language model was called, so example C is reasoning, not evidence.
- PDFs. Example A is Markdown; extracting text from PDFs is messier, and stage 3 depends on it.
- A second real embedding model. Another vector space was simulated, except for the pooling test.
