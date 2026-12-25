# Unstructured Data to AI Models: Review and Proposal

> **Status: proposal for discussion, 2026-12-25. Nothing here is built or decided.** It reviews what Invaract can do today for
> jobs that parse documents, chunk them, embed them and load an index, and proposes what to add. Section 9 lists the
> decisions needed before a design is written.

## 1. Summary

**The gap.** These pipelines fail without an error. A parser returns nothing for a third of the PDFs, a chunker drops the
end of each page, a model is changed and half the index is in another vector space. The job succeeds, the index loads, and
answers get worse. I ran a small parse, chunk and embed job through the `invaract` package under the strictest contract it
accepts, with 14 such faults injected one at a time. **11 of the 14 were published** (section 3).

**Why Invaract fits.** Its Python package already stages every output and publishes nothing unless the whole run passes. That
is the hard part of stopping a bad index from going live, and it exists. What is missing is something to check: the contract
has no words for a vector, for "every document is accounted for", for "this text came from that document", or for a model.

**The proposal, in four parts:**

1. **Vectors as a type**, in the Open Data Contract Standard's own terms (ODCS 3.2 added one).
2. **Rules between an output and its source**: every document accounted for, every chunk a real piece of its document,
   labels such as access restrictions carried from document to chunk.
3. **Models declared in the contract** and called by name, as datasets are now. This is the only way to know which model ran.
4. **A record of each run**, stating for each guarantee how it is known: checked, observed, sampled or only declared.

**Where to start.** Python first, on tables of chunks and vectors in Parquet, Delta, Iceberg or PostgreSQL. Parts 1 and 2
alone would have stopped 10 of the 11 faults, need no model integration, and cost well under a second per 100,000 chunks.

**The idea I would back most** is in section 5.1: treat sending text to a hosted model as a *write* to a third party. Contracts
and policies already govern where data may go, and today that path is invisible to them.

## 2. The flow, and how each step fails quietly

| Step | What goes wrong with no error | Can Invaract see it today? |
|---|---|---|
| **Collect** files | Files unreadable, skipped, or added after listing; deleted files stay in the index | No. A folder of PDFs is not a format it reads |
| **Parse** to text | Empty text from a scanned page; tables flattened; a parser upgrade changes every document | No |
| **Chunk** | Text lost between chunks; duplicates; chunk ids that change on every run | No |
| **Enrich** (titles, summaries) | Model-written text stored beside source text with nothing to tell them apart | No |
| **Embed** | Model changed; text longer than the model accepts is cut off; empty or invalid vectors; text sent to a third party | Only an empty vector, or the wrong number type |
| **Load** the index | Old and new vectors mixed; deleted documents still returned; access restrictions lost | Only for a table it writes. Dedicated vector stores are not seen |
| **Query** | The question is embedded with another model than the documents were | No |

Two of these are widely reported and hard to notice:

- **A model swap that keeps the vector size.** The index accepts every write and every query runs; only relevance suffers
  ([Microsoft](https://techcommunity.microsoft.com/blog/azure-ai-foundry-blog/vector-drift-in-azure-ai-search-three-hidden-reasons-your-rag-accuracy-degrades-/4493031)
  advises binding an index to one model for its whole life).
- **Cut-off text.** Embedding libraries can drop text past a model's limit
  [without a message](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/discussions/54), so the vector describes
  only the start of the chunk.

## 3. What I tested

The job read 10 documents, cut them into 30 chunks of 40 characters, and embedded each with a stand-in model (8 numbers per
vector). The contract declared every column required, a text length, a fixed model name, and `runtimeDataQuality` was on.

| Fault injected | Today | With the rules proposed in 4.1 and 4.2 |
|---|---|---|
| Vectors of the wrong size | **published** | refused |
| Vectors of mixed sizes | **published** | refused |
| Not-a-number vectors | **published** | refused |
| All-zero vectors | **published** | refused |
| A null inside a vector | **published** | refused |
| Half the documents missing | **published** | refused |
| Text after the first chunk lost | **published** | refused |
| Chunks naming a document that does not exist | **published** | refused |
| Every chunk duplicated | **published** | refused |
| No rows at all | **published** | refused |
| Model swapped, the `model` column still naming the old one | **published** | **still passes** (needs 4.3) |
| Model changed, the `model` column saying so | refused | refused |
| A null vector | refused | refused |
| 64-bit numbers instead of 32-bit | refused | refused |

The right-hand column comes from a throwaway script, not from engine code. It also passed the clean job.

**Cost.** On 100,000 chunks with 1,024-number vectors (410 MB), checking vector size, validity and scale took 0.04 s, comparing
each chunk with its source text 0.04 s, and finding gaps 0.01 s, on made-up data already in memory. Reading the source text
back would add to that.

**Four things found on the way that are wrong or misleading today**, whatever is decided about the rest:

1. **A vector's size cannot be declared.** Arrow's fixed-size list becomes a plain `array` and its size is dropped
   (`ArrowSchemas.scala`).
2. **ODCS's vector declaration is ignored without a warning.** A field with `logicalTypeOptions: { dimensions: 1536 }` was
   published holding 8-number vectors, and nothing was logged.
3. **`length: { exact: 8 }` on a vector column refuses a correct vector.** The run-time check counts the characters of the
   vector printed as text. Validation does warn that `length` is for strings. The refusal then puts vector values in the
   message and the published event.
4. **`invaract-lint` reports nothing for AI libraries.** A job that called OpenAI, read a PDF with `pypdf` and wrote to
   Chroma, Qdrant, Pinecone, LanceDB and a FAISS file passed with exit status 0. Strict mode, which watches network
   connections as a job runs, should see the hosted calls; I did not test that.

## 4. The proposal

### What a contract could look like

The names below are placeholders to react to, not a settled format.

```yaml
id: support_kb
version: "1.0.0"

inputs:
  - name: manuals
    type: SOURCE
    location: s3://kb/manuals
    format: files                    # new: a folder of documents, read as one row per file

models:                              # new
  - name: embedder
    model: text-embedding-3-small
    endpoint: https://api.openai.com
    maxInputTokens: 8192

outputs:
  - name: pages                      # the parsed text, kept so chunks can be checked against it
    type: DATA_ASSET
    location: lake.kb.pages
    format: iceberg
  - name: rejects                    # what could not be parsed, and why
    location: lake.kb.rejects
    format: iceberg
  - name: chunks
    type: DATA_ASSET
    location: lake.kb.chunks
    format: iceberg
    schema:
      fields:
        - { name: doc_id, type: string, required: true }
        - { name: chunk_id, type: string, required: true }
        - { name: start, type: integer, required: true }
        - { name: end, type: integer, required: true }
        - { name: text, type: string, required: true }
        - { name: access, type: string, required: true }
        - name: embedding
          type: vector               # new; the options are ODCS 3.2's own names
          required: true
          vector: { dimensions: 1536, elementType: float32, normalized: true, embeddingModel: embedder }

rules:                               # new rule types
  - { type: unique_key, output: chunks, columns: [chunk_id] }
  - { type: account_for_every, source: manuals, key: doc_id, in: [pages, rejects], maxRejected: 2% }
  - { type: span_of, output: chunks, source: pages, key: doc_id, text: text, start: start, end: end, maxUncovered: 0% }
  - { type: carry, output: chunks, source: manuals, key: doc_id, columns: [access] }
```

### 4.1 Vectors as a type

ODCS 3.2 defines `vector` with `dimensions`, `elementType`, `distanceMetric`, `normalized`, `embeddingModel` and
`embeddingModelVersion` ([RFC 0042](https://github.com/bitol-io/tsc/blob/main/rfcs/approved/odcs-v3.2.0/0042-vector-type.md)).
MISSION.md commits to building on ODCS, so Invaract should use those names and be what *enforces* them.

- **Always checked:** size, number type, no nulls inside, no invalid or all-zero vectors, and length 1 when `normalized: true`.
- **The vector space is part of the type.** Two vector columns are compatible only when model and version match, even at the
  same size. `ContractCompatibility` would class a model change as breaking, and the cross-contract lint would flag a
  search service whose contract names another model than the index it reads. That catches the query-time mismatch, for
  every team that has a contract, before anything runs. It is the clearest use of "contracts as a type system".

### 4.2 Rules between an output and its source

Today's run-time checks look at one row at a time. These compare a whole output with where it came from. They are exact, not
statistical, and need no understanding of the parser or chunker.

| Rule | What it guarantees |
|---|---|
| `account_for_every` | Each source document is in the output or in a rejects table with a reason. None disappears |
| `span_of` | Each chunk is exactly the text between two positions in a source document, and at most a set share is left out. Every citation can then be traced to its place |
| `carry` | Each chunk has its document's access label, licence, language or trust level, unchanged |
| `unique_key` | No chunk is loaded twice |

`carry` matters beyond quality. An index that loses access restrictions shows restricted text to anyone who asks. Python jobs
cannot follow sensitivity tags today, because the checker cannot see the job's code. Matching rows by document key gives an
exact answer without it.

`span_of` fits chunkers that cut text. One that rewrites it (adds a heading, tidies white space) must keep the original
piece in one column and the rewritten text in another. That separation is worth having: it is also what tells source text
from model-written text.

### 4.3 Models declared in the contract, called by name

A `model` column holds whatever the job writes in it, which is why the swap in section 3 passes. Invaract solved this for
locations: the job says `invaract.read("orders")` and the contract says where that is. Models can work the same way: the job
asks for `embedder`, and the contract says which model that is.

How sure Invaract can be depends on who makes the call, and it should say so:

| How the model is called | What is known |
|---|---|
| Through Invaract, to a local model | The exact model files, by hash |
| Through Invaract, to a hosted model | The model name asked for and the one the service reports |
| By the job's own code, handed the declared name | Only that the job was told which to use |

Two checks come with it:

- **Input length.** Refuse or report text longer than the model accepts, counted with the model's own tokenizer.
- **A known-answer test.** A provider can change a model behind the same name. Embedding a few fixed texts each run and
  comparing with stored vectors detects that. Before appending to an existing table, re-embedding 50 of its rows would
  meet at least one from another model 92% of the time if 5% are wrong, but only about 40% of the time if 1% are.

To keep this small: support one HTTP shape (the OpenAI-compatible embeddings call, which many services offer) and one local
library, and let anything else use the third row. Invaract should not become a model client.

### 4.4 A record of each run

This is the self-documenting part. Every run already publishes events, and each could add up to a record a person can read,
stored beside the output:

```
support_kb@1.0.0   run 7f3a   PASSED, published lake.kb.chunks snapshot 8812
  Collect  1,204 files
  Parse    docling 2.x     1,189 parsed   15 rejected (11 scanned, 4 encrypted)
  Chunk    job code #a91c  18,402 chunks, 0.0% of text left out
  Embed    text-embedding-3-small   18,402 vectors   text sent to api.openai.com

  Checked   every file accounted for; every chunk found in its source; access labels carried; vectors valid
  Observed  the embedding service reported text-embedding-3-small
  Sampled   50 of 211,000 existing vectors re-embedded, all matched
  Declared  the parser's settings (Invaract did not see them used)
```

**The last four lines are the point.** Invaract's promise is that a pass can be trusted, and most of an AI pipeline is code
nobody can prove anything about. Grading each statement keeps the promise honest. It extends MISSION.md's existing split
between observed, declared and verified lineage.

The same facts belong in the validation event and the OpenLineage facets, so catalogues get them too. I found no OpenLineage
facet for embeddings or documents, so Invaract would define its own.

**Text must stay out of it.** Refusals quote example values today. For documents they should name ids and positions only.

## 5. What is often missing in this space

These are the ideas I think add most beyond the basic flow, best first. All reuse machinery Invaract already has.

### 5.1 Sending text to a model is a write

Embedding with a hosted model hands every document to another company. Data platforms control tables and buckets closely and
often leave this path out. If a model has an endpoint in the contract, it can be treated as a destination, and existing
policy applies: "nothing tagged `restricted` goes to an external model", "only these endpoints are approved", "stay in the
EU". An organizational policy can require it of every contract, and the job's author cannot switch it off.

It needs 4.3 and the lint additions. Strict mode is the backstop for calls made around the package.

### 5.2 Proof that a deletion happened

When a document is removed at the source, its chunks and vectors should go too. A rule can require that no chunk refers to a
document missing from the current source list, and the run record then shows a dated, checked statement for that index.

The limit must be stated: some vector databases only
[mark a vector as deleted](https://arxiv.org/pdf/2606.18497) and keep it on disk. Invaract can show that rows are gone from the
table, not that a database erased them.

### 5.3 "What must be redone?"

Upgrading a parser or changing chunk size should not mean guessing what to rebuild. If each chunk stores a fingerprint of the
steps that made it, then:

- a table holding chunks from two versions of a step is detected and can be refused;
- a planned change can be costed first: "changes chunking: 18,402 chunks and vectors to redo; parsing unaffected".

Spark fingerprints already include a function's code. The Python adapter has no fingerprints, so this is new work there.

### 5.4 Do not publish an index that got worse

The checks above say an index is well formed, not that it is good. Teams with a retrieval test ("these 50 questions should
find these documents") usually run it after release. Because outputs are staged, Invaract can hold publication until the
team's own test, run against the staged data, reports a score above the contract's minimum. The team owns the test;
Invaract enforces the gate and records the score.

### 5.5 Trust labels for outside text

Instructions hidden in documents are a known way to mislead AI systems. Invaract should not claim to detect them.
It can guarantee something simpler: that text from an untrusted source is still labelled untrusted when it reaches the
model, using the `carry` rule.

### 5.6 The same rules for training sets

Fine-tuning data has the same needs: licence carried on every row, sources accounted for, and no overlap between training and
test data. That last one is a common and damaging mistake and an easy exact rule. A later step, but 4.2 should be
designed not to rule it out.

## 6. Which engine does what

| | Python (`invaract` package) | Spark | Beam |
|---|---|---|---|
| When it checks | After the data is made, before it is published | Before the job writes | Before the pipeline starts |
| Vector type | Everything in 4.1 | The type; the values only where the plan proves them | The type |
| Rules against the source | All, exactly | A different kind of proof: the plan shows `access` is copied from the source column | Not at first |
| Which model | Observed, through 4.3 | The function's name and code; not the model it calls | Not at first |

**Start with Python.** Much parsing and embedding code is Python, the rows exist before publication, and outputs are staged.
Spark is a strong second, since it can show a label is copied for *every* run, not only this one, but it cannot check row
values. Each new check becomes a `Capability`, so an adapter that lacks it refuses a contract that needs it, as now.

**Vector databases.** Govern the table of chunks and vectors first and treat a vector database as a copy loaded from it.
Most of the guarantees attach to the table. Direct support should follow only for stores that can switch over in one step;
which can is a survey to do, not something I have checked.

**The main gap to plan for: updating an index in place.** The Python package only overwrites or appends. Real indexes change a
few documents at a time, which means deleting and replacing by document. Until that exists, users rebuild whole tables or
partitions, which is fine for small and medium collections and expensive for large ones.

## 7. Phases

Each phase is useful alone and can be the last. Sizes are relative to each other.

| Phase | Contents | Size | Done when |
|---|---|---|---|
| **0. Fix what misleads** | Warn when ODCS vector options are ignored; make `length` on a non-text column a contract error; add AI libraries and vector stores to the lint; say in the user docs what is not covered | Small | The four findings of section 3 are closed |
| **1. Vectors** | 4.1 in the contract, the checker, the package, and the cross-contract check; Spark and Beam check the type | Medium | The vector faults in section 3 are refused, in a real job |
| **2. Rules against the source** | 4.2, with a rejects table; refusals that name ids, not text | Medium to large | All ten faults are refused; a worked example in the docs |
| **3. Models and the run record** | 4.3, 4.4 and 5.1; `format: files` | Large | A swapped model is refused; a restricted document cannot reach an unapproved endpoint |
| **4. Living indexes** | Replace by document; 5.2 and 5.3 | Large | One changed document updates only its own chunks |
| **5. By demand** | 5.4, 5.5, 5.6, Spark proofs for `carry`, direct vector stores | Varies | Users ask |

Phase 2's rules are not only for AI. "Every input row is accounted for" and "this column is carried unchanged" suit ordinary
jobs too, which makes it the safest investment here. Phase 3 is where the product becomes different from others.

## 8. What Invaract should not become

- **A parser, chunker or pipeline framework.** Docling, LangChain, CocoIndex and others do this. Invaract checks their output.
- **A judge of meaning.** Whether a chunk is a sensible piece of text is not something it can check exactly.
- **A user of AI to check AI.** A verdict that can change between two identical runs breaks "deterministic verification".
- **A detector of hidden instructions.** A false sense of safety is worse than none.
- **A guard on queries.** Contracts can describe the search side (4.1); sitting in the path of live queries is another product.

**Others nearby.** CocoIndex describes
[incremental processing with lineage back to the source](https://cocoindex.io/docs-v0/getting_started/overview/), for pipelines
written in it. A research system, [GovernRAG](https://arxiv.org/pdf/2612.02208), is described as recording chunk counts, model
and vector size in a contract and blocking *answers* when they no longer match. I did not find a tool that checks an existing
job against a contract and stops the index being *published*, but this was a short search, not a market study.

## 9. Decisions needed

1. **Is Python first right?** I recommend yes. If your users embed mainly in Spark, phase 1 stays and phase 2 changes shape.
2. **Should Invaract make model calls?** I recommend yes, in the narrow form of 4.3. Without it, "which model ran" is never more
   than the job's word, and 5.1 rests on strict mode alone.
3. **Must parsed text be kept as an output?** `span_of` needs it. I recommend yes when that rule is used: it doubles storage of
   text, and makes re-chunking possible without re-parsing.
4. **ODCS form or Invaract's own?** I recommend ODCS's names inside a `vector:` block, as `csv:` does today, and accepting
   `logicalType: vector` with `logicalTypeOptions` as the same thing.
5. **How strict by default?** I recommend that a declared `vector` always gets the full 4.1 checks, without needing
   `runtimeDataQuality`: a type that is declared and not checked is what section 3 shows going wrong.

**Two costs to accept knowingly.** New fields on `Field` and `Contract` break binary compatibility, which this repository treats
as a deliberate, documented step. And every setting must work from outside the job; calling models by name is a change to
the job's code, like the package's `read` and `write`, so it needs the same stated exception.

**What would settle most of this:** one real pipeline of yours, or a user's, run through phases 1 and 2 as a prototype.

## 10. What was not verified

- Nothing was run on Spark or Beam. Their columns in section 6 come from the capability declarations and design docs.
- The test used a stand-in model and invented text, not a real parser or embedding service.
- GovernRAG and the paper on deleted vectors are cited from search summaries; arxiv.org is blocked from this environment.
- PostgreSQL's `vector` column type has not been tried through the package's PostgreSQL support.
- Legal duties on records and data governance, such as the EU AI Act's, are likely relevant to 4.4 and 5.2. I did not
  establish what they require, so nothing here relies on them.
