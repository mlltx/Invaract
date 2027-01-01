# invaract-beam

Checks an Apache Beam pipeline written in Python against an [Invaract](https://github.com/mlltx/Invaract) data contract
before it is submitted, with no change to the job:

```bash
pip install --no-index \
     --find-links https://github.com/mlltx/Invaract/releases/expanded_assets/jars-latest \
     invaract-beam
python my_job.py --runner=invaract_beam.InvaractRunner --invaract_delegate=DataflowRunner \
    --invaract_contract=contracts/orders_report.yaml ...
```

[Run Invaract on Your Beam Pipelines](https://mlltx.github.io/Invaract/getting-started/run-on-beam/) goes through it step by
step, including how to have the contract drafted for you.

The runner writes the pipeline's portable form to a file and runs Invaract's checker on it. The wheels for Linux and macOS
carry the checker as a native program; the one for every other system carries it as a jar, and needs Java 11 or later. An
install from this source directory carries neither: name a checker jar with `INVARACT_BEAM_CHECKER_JAR`. A pipeline its contract refuses raises `invaract_beam.ContractViolation`; one
that could not be checked raises `invaract_beam.CheckNotRun`. Neither is submitted.

This package only bridges to the checker: every decision is made there. The user guide is the docs site's "Use Invaract with
Beam Python Pipelines"; the design is `docs/BEAM_PYTHON_ADAPTER.md`. Tests: `python -m pytest` here, and beam-adapter's
`BeamPython*` suites for the end to end runs.
