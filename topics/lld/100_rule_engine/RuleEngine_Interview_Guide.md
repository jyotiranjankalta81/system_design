# 100. Design a Rule Engine — Complete LLD Interview Guide

> **Priority:** P2 | **Key Concepts:** Specification Pattern (`Specification<T>` with `and`/`or`/`not` combinators), Strategy / Action Execution, Priority-Ordered Rule Registry, Conflict Resolution Policies, `ReentrantReadWriteLock` Hot-Reload  
> **Code:** [RuleEngineFramework.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/100_rule_engine/RuleEngineFramework.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Use Cases:** Is this a generic rule engine usable for fraud detection, dynamic discounts, or loan eligibility? *(Yes—parameterized over typed fact objects `RuleEngine<F, R>`.)*
2. **Condition Composition:** How are conditions modeled and combined? *(Using the **Specification Pattern** `Specification<F>` with composable `.and()`, `.or()`, `.not()` combinators.)*
3. **Rule Ordering & Conflict Resolution:** What if multiple rules match the same input facts?
   - `ALL_MATCHING`: Execute all matching rules in priority order (`highest priority` first).
   - `FIRST_MATCH`: Execute only the highest-priority matching rule and stop.
   - `CHAIN_WITH_HALT`: Execute matching rules until a rule marks `EvaluationContext.halt()`.
4. **Dynamic Updates (Hot Reload):** Can rules be registered, disabled, or removed at runtime while evaluations are running? *(Yes—protected by `ReentrantReadWriteLock`.)*
5. **Auditability / Explainability:** Should the engine return which rules fired, why, and execution trace? *(Yes—`EvaluationResult<R>` lists matched rule IDs and outputs.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class Specification~F~ {
        <<interface>>
        +isSatisfiedBy(F facts) boolean
        +and(Specification~F~ other) Specification~F~
        +or(Specification~F~ other) Specification~F~
        +not() Specification~F~
    }

    class RuleAction~F, R~ {
        <<interface>>
        +execute(F facts, EvaluationContext~R~ ctx)
    }

    class Rule~F, R~ {
        -String ruleId
        -String name
        -int priority
        -boolean enabled
        -Specification~F~ condition
        -RuleAction~F, R~ action
        +matches(F facts) boolean
        +fire(F facts, EvaluationContext~R~ ctx)
    }

    class ConflictResolutionPolicy {
        <<enumeration>>
        ALL_MATCHING
        FIRST_MATCH
        CHAIN_WITH_HALT
    }

    class RuleEngine~F, R~ {
        -List~Rule~F, R~~ sortedRules
        -ConflictResolutionPolicy policy
        -ReentrantReadWriteLock rwLock
        +registerRule(Rule~F, R~)
        +unregisterRule(String ruleId) boolean
        +setRuleEnabled(String ruleId, boolean enabled)
        +evaluate(F facts) EvaluationResult~R~
    }

    Rule *-- Specification : condition
    Rule *-- RuleAction : action
    RuleEngine o-- Rule : priority-ordered
    RuleEngine --> ConflictResolutionPolicy
```

---

## 3. SOLID Principles & Design Patterns Applied

1. **Specification Pattern (`Specification<F>`):**
   - Encapsulates reusable business predicates (e.g., `CreditScoreAbove(720)`, `CountryIn("US", "CA")`, `AmountExceeds(10000)`).
   - Supports Boolean algebra (`specA.and(specB.or(specC.not()))`) without writing monolithic `if/else` trees.
2. **Strategy Pattern (`RuleAction<F, R>` & `ConflictResolutionPolicy`):**
   - Decouples *when* a rule fires (`Specification`) from *what* it does (`RuleAction`) and *how* multiple matches resolve (`ConflictResolutionPolicy`).
3. **Open/Closed Principle (OCP):**
   - Adding a new business rule or predicate requires implementing a new `Specification` / `Rule` and calling `registerRule()`—zero modifications to `RuleEngine` core code.
4. **Immutable Snapshot Evaluation / `ReadWriteLock`:**
   - Under `readLock`, multiple evaluation threads run concurrently against the priority-sorted rule list; `registerRule` / `unregisterRule` acquire `writeLock` atomically and maintain sorted priority order.

---

## 4. Concurrency, Determinism & Edge Cases

- **Deterministic Tie-Breaking:** If two rules share the same `priority`, sort stably by `(priority DESC, registrationSeq ASC)` so evaluation order is 100% deterministic across runs.
- **Short-Circuiting & Error Isolation:** What if a rule throws during `evaluate()`? Either wrap with rule ID context so callers know *which* rule failed, or support fail-fast vs skip-and-log policies.
- **Hot-Reload Safety:** Evaluators hold `rwLock.readLock()` only while reading the snapshot or executing pure in-memory rules, or copy a lightweight immutable list snapshot under the read lock if actions perform I/O (preventing writer starvation).

---

## 5. Complexity & Interview Rapid-Fire Q&A

| Operation | Complexity | Notes |
| :--- | :--- | :--- |
| `registerRule(rule)` | $O(R \log R)$ | Infrequent admin/hot-reload write |
| `evaluate(facts)` | $O(R \cdot C)$ | $R$ rules, $C$ spec cost; $O(k)$ on `FIRST_MATCH` |

**Q1: How does a production rule engine optimize evaluating 10,000 rules instead of scanning linearly?**  
*A:* Use the **Rete algorithm** (builds a discrimination DAG sharing common predicate nodes across rules) or index rules by primary discriminator fields (e.g., `country`, `eventType`) to prune 95%+ of non-matching rules in $O(1)$.

**Q2: Why separate `Specification<F>` from `RuleAction<F, R>`?**  
*A:* Reusability and composability: the same `HighRiskIpSpec` can be reused in both a Fraud Blocking rule and a Step-Up MFA rule with completely different actions.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_100 lld/100_rule_engine/RuleEngineFramework.java
java -cp /tmp/lld_100 RuleEngineFramework
```
