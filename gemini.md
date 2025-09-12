# Tiger Style (Python)

Use these rules when reading, editing, or generating Python in this repository. Prefer clarity, safety, and predictable performance. Keep functions short and keep control flow centralized.

## Core Priorities (in order)

1. **Safety** → correctness, explicitness, bounded resources.
2. **Performance** → design for throughput/latency early; be predictable.
3. **Developer Experience** → readable names, consistent structure, few dependencies.

## Fundamental Principles

- **Complexity is the enemy**: Try to fix things at the cause, not the symptom
- **Measure twice, cut once**: Think before coding, design before implementing
- **Deep modules**: Design for modules that offer a lot of functionality through a simple interface
- **Working code isn't enough**: Code should be designed for ease of reading, not ease of writing
- **Information hiding**: Hide implementation details behind clean interfaces
- **Design it twice**: Consider multiple approaches before implementing
- **Descriptive names**: Names should reflect conceptual meaning, not implementation
- **No side effects**: Functions should not have hidden behaviors
- **Program into your language**: Use Python idioms, don't fight the language
- **Defensive programming**: Validate inputs, handle edge cases gracefully
- **Loose coupling, high cohesion**: Minimize dependencies between modules
- **Design for change**: Make code easy to modify and extend
- **Iterative refinement**: Improve code through multiple passes
- **Favor clear code over clever code**: Optimize for readability
- **Design for testability**: Make code easy to test in isolation

---

## Safety

### Control & Limits

- **Prefer simple, explicit control flow.** Avoid clever branching; keep the primary decision logic in a parent function. Leaf helpers should be **pure** and return data instead of mutating state.
- **Avoid recursion** in production paths; use explicit stacks/loops to keep execution bounded.
- **Keep functions short** (target ≤ 70 LOC). Split into focused helpers.
- **Set explicit limits** on loops, queue sizes, batch sizes, cache sizes, and retries. Fail fast on exceeded limits and log context.

### Memory & Types

- **Type everything** with `typing` and enforce with `mypy --strict` (or project default). No untyped public APIs.
- **Minimize variable scope.** Declare variables close to usage; prefer immutable data (`tuple`, `Mapping`) where possible.
- **No surprise mutation.** Functions either mutate a passed‑in object **or** return a new one—never both. Document mutation explicitly in the docstring.

### Errors & Assertions

- **No silent failures.** Always handle and propagate errors intentionally; never swallow exceptions broadly.
- **Use assertions for invariants** and for pre/post‑conditions on non‑user input (programmer errors). Assertions may be conditional on debug mode; business‑logic validation must raise exceptions.
- **Treat warnings as errors** in CI/tests (see Tooling). Avoid relying on library defaults—**set options explicitly**.

### I/O and External Boundaries

- Validate and sanitize inputs at module boundaries. Convert ambiguous values to precise domain types (e.g., `Decimal` for money, `timezone-aware datetime`).
- Time, randomness, and I/O should be injectable (pass clock, RNG, and clients); avoid hidden globals/singletons.

---

## Performance

### Design for Performance Early

- Do quick **napkin math** before building. Write down target RPS/latency, object counts, and memory growth.
- Choose algorithms and data structures based on big‑O **and** constant factors relevant to expected sizes.

### Efficient Resource Use (optimize slowest first)

1. **Network**: reuse connections/sessions; batch requests; avoid chatty protocols.
2. **Disk**: stream and chunk; prefer buffered I/O; avoid small sync writes.
3. **Memory**: avoid accidental copies; reuse buffers; consider generators/iterators.
4. **CPU**: avoid unpredictable branching; cache pure results (`functools.lru_cache`); precompile regex.

### Predictability

- Keep hot paths branch‑predictable; avoid data‑dependent megaswitches if a lookup table suffices.
- Do not rely on “the optimizer”; write clear code that is fast by construction.

### Batching

- Amortize expensive calls (DB/network/serialization). Prefer “read/process/write” in chunks with backpressure.

---

## Developer Experience

### Naming

- Use **descriptive nouns/verbs**; avoid project‑local abbreviations. Prefer `snake_case` for names.
- Include **units/qualifiers** in identifiers in descending significance order, e.g. `latency_ms_max`, `size_bytes`.
- Use comments to **explain why decisions were made**, not just what the code does.

### Organization

- Order modules top‑down: public API and high‑level workflow first; details later.
- **Simplify function signatures**: few parameters; prefer simple return types. Return `None` vs bool when appropriate to reduce dimensionality.
- Construct large objects **in place** where declared.

### Consistency & Tooling

- Consistent indentation (4 spaces), line length ~100.
- Minimize external dependencies; prefer stdlib first.

---

## Off‑By‑One & Arithmetic

- Treat **index**, **count**, and **size** as distinct. Document whether ranges are inclusive/exclusive.
- Be explicit with division and rounding (`math.floor`, `ceil`, `round(ndigits=…)`) and currency via `Decimal` with quantize.

---

## Python‑Specific Guidance

- **Runtime checks**: use `assert` for programmer invariants; use explicit exceptions for user/data errors.
- **Immutability defaults**: prefer dataclasses with `frozen=True` or `attrs(frozen=True)` for value types.
- **Concurrency**: prefer `asyncio` for high‑concurrency I/O; avoid mixing threads and asyncio without need; bound task concurrency (e.g., `Semaphore`).
- **Logging**: structured logs; avoid print; include correlation IDs and key units in field names.
- **Testing**: exhaustive negative tests; property‑based tests for invariants (e.g., `hypothesis`).

---

## Tooling & CI Enforcement (reference)

- **Formatting/Linting**: Black + Ruff (ruff config owns rules; black handles formatting).
- **Type checking**: `mypy --strict` (loosen per‑module with explicit comment + justification).
- **Tests**: `pytest -q` with coverage thresholds; property‑based tests via `hypothesis`.
- **Warnings as errors**: `pytest -W error` and `PYTHONWARNINGS=error` in CI.
- **Security**: `pip-audit` (or `uv`/`pip-tools`), `bandit` for basic checks.
- **Docs**: require docstrings for public APIs that document **units**, invariants, and error cases.
