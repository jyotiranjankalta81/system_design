# Snake and Ladder — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Board Size & Customization**: Is the board fixed at 100 cells or configurable ($N$ cells) with custom snakes/ladders? *(Configurable $N$, default 100, with cycle-free validation.)*
2. **Dice Rules**: Single 6-sided die, multiple dice, or deterministic dice for testing? *(Pluggable `DiceStrategy`: `StandardDice`, `MultiDice`, `LoadedSequenceDice`.)*
3. **Winning Rule**: Must the player roll the exact number to hit cell $N$ (`ExactRollWinRule`), or does overshooting $N$ still win (`OvershootAllowedWinRule`)? *(Pluggable `WinRuleStrategy`.)*
4. **Special Turn Rules**: Does rolling a 6 grant an extra turn, and what happens on 3 consecutive 6s? *(Pluggable `TurnPolicy`: `StandardTurnPolicy` and `ExtraTurnOnSixTurnPolicy` with 3-consecutive-6s forfeit & revert.)*
5. **Chained Jumps & Cycles**: Can a ladder end where a snake starts? What prevents infinite loops? *(Cycle detection via graph traversal at board construction time.)*

### Functional Requirements (FR)
- **FR1**: Configure a `Board` of size $N$ with `Snake` (`start > end`) and `Ladder` (`start < end`) `JumpEntity` instances.
- **FR2**: Validate board invariants: no out-of-bounds jumps, no jump starting on winning square $N$, no duplicate start cells, and **zero cycles**.
- **FR3**: Support 2+ players taking turns via `playNextTurn()` or `playToCompletion()`.
- **FR4**: Support pluggable `DiceStrategy`, `WinRuleStrategy`, and `TurnPolicy`.
- **FR5**: Manage multiple concurrent game sessions via `SnakeAndLadderGameManager`.

### Non-Functional Requirements (NFR) & Core Invariants
- **Cycle-Free Board Invariant**: Following `start -> end` pointers from any cell must terminate in finite steps.
- **Bounded Positions**: Every player's position always satisfies $0 \le \text{pos} \le N$.
- **Thread Safety**: Concurrent `playNextTurn()` calls on the same `GameSession` are serialized via `ReentrantLock`; separate `GameSession` instances run in parallel without lock contention.

---

## 2. Core Entities, Class Diagram & State Machine

```mermaid
classDiagram
    class SnakeAndLadderGameManager {
        -Map~String, GameSession~ sessions
        +createGame(Board, List~Player~, DiceStrategy, WinRuleStrategy, TurnPolicy) GameSession
        +getGame(String gameId) GameSession
    }

    class GameSession {
        -String gameId
        -Board board
        -List~Player~ players
        -DiceStrategy diceStrategy
        -WinRuleStrategy winRule
        -TurnPolicy turnPolicy
        -GameStatus status
        -Player winner
        -List~MoveRecord~ history
        -ReentrantLock lock
        +playNextTurn() MoveRecord
        +playToCompletion(int maxTurns) Player
    }

    class Board {
        -int size
        -Map~Integer, JumpEntity~ jumps
        +resolveJumps(int pos) List~JumpEntity~
    }

    class JumpEntity {
        <<abstract>>
        -int start
        -int end
        -JumpType type
    }

    class Snake
    class Ladder

    class DiceStrategy {
        <<interface>>
        +roll() int
        +maxSingleTurnBonusTrigger() int
    }

    class WinRuleStrategy {
        <<interface>>
        +resolveTarget(int current, int roll, int boardSize) int
        +isWinningPosition(int pos, int boardSize) boolean
    }

    class TurnPolicy {
        <<interface>>
        +evaluateTurn(TurnContext) TurnOutcome
    }

    SnakeAndLadderGameManager "1" *-- "many" GameSession
    GameSession --> Board
    GameSession --> DiceStrategy
    GameSession --> WinRuleStrategy
    GameSession --> TurnPolicy
    Board "1" *-- "many" JumpEntity
    JumpEntity <|-- Snake
    JumpEntity <|-- Ladder
```

### Turn & Game State Flow

```mermaid
stateDiagram-v2
    [*] --> IN_PROGRESS : "2+ players & valid cycle-free board"
    IN_PROGRESS --> IN_PROGRESS : "Normal roll / extra turn on 6 / 3rd 6 reverts streak"
    IN_PROGRESS --> FINISHED : "Player lands on boardSize (winRule satisfied)"
    FINISHED --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Strategy Pattern** | `DiceStrategy`, `WinRuleStrategy`, `TurnPolicy` | Decouples randomness/dice count, overshoot rules, and 6-streak turn rules from `GameSession` orchestration. |
| **Factory / Builder** | `Board.Builder` accumulating `Snake`/`Ladder` entities and running full cycle validation in `build()` | Guarantees every constructed `Board` instance is immutable and cycle-free from birth. |
| **Template / Inheritance** | `JumpEntity` base with `Snake` (`start > end`) and `Ladder` (`start < end`) subclasses | Allows uniform jump resolution in `Board.resolveJumps()` while enforcing domain-specific direction invariants in constructors. |
| **Single Responsibility (SRP)** | `Board` owns spatial jump graph & cycle validation; `GameSession` owns turn loop and player state; `GameManager` owns multi-game registry | Each class has one clear reason to change. |

---

## 4. Thread Safety, Concurrency & Cycle Detection

1. **Cycle Detection Algorithm (`Board.Builder.validateCycleFree`)**:
   - Models `jumps` as a directed functional graph where each node has out-degree $\le 1$.
   - Uses 3-color DFS (`UNVISITED = 0`, `VISITING = 1`, `VISITED = 2`) over all jump start nodes in $O(J)$ time and $O(J)$ space to reject direct 2-cycles (`10 -> 30 -> 10`) and indirect $k$-cycles (`5 -> 20 -> 40 -> 5`).
2. **Extra Turn & Consecutive 6s Streak State**:
   - `GameSession` tracks `consecutiveSixes` and `streakStartPosition` for the active player.
   - If the player rolls 6 for the 1st or 2nd time (and hasn't won yet), `ExtraTurnOnSixTurnPolicy` keeps `currentPlayerIndex` unchanged.
   - On the 3rd consecutive 6, the turn is forfeited, the player reverts to `streakStartPosition`, `consecutiveSixes` resets to 0, and control passes to the next player.
3. **Multi-Game Concurrency**:
   - `SnakeAndLadderGameManager` stores sessions in a `ConcurrentHashMap<String, GameSession>`.
   - Each `GameSession` uses its own `ReentrantLock`, so 100 concurrent games execute with zero cross-game contention, while concurrent `playNextTurn()` calls on the same session remain strictly serialized.

---

## 5. Extensibility & Trade-offs

| Decision | Chosen Approach | Alternative | Trade-off |
|---|---|---|---|
| **Chained Jumps** | Allowed if cycle-free (`resolveJumps` follows chain) | Disallow any `jump.end` equal to another `jump.start` | Allowing acyclic chains is more general while 3-color DFS prevents infinite loops; easy to tighten to strict non-overlapping endpoints via a one-line check if desired. |
| **3-Sixes Penalty** | Revert to `streakStartPosition` (before the 3 sixes) | Only void the 3rd roll and stay at current cell | Reverting to `streakStartPosition` is the classic tournament rule and is isolated inside `ExtraTurnOnSixTurnPolicy`, making it trivial to customize. |
| **Infinite Game Guard** | `playToCompletion(int maxTurns)` safety cap | Unbounded `while` loop | Prevents pathological boards (e.g., dense snakes + `ExactRollWinRule`) from hanging a server thread. |

---

## 6. Complexity Analysis & Interview Rapid-Fire Q&A

- **Time Complexity**:
  - `Board.Builder.build()`: $O(J)$ where $J$ is the number of snakes and ladders.
  - `playNextTurn()`: $O(C)$ where $C$ is chain length of jumps at destination (typically $O(1)$).
- **Space Complexity**: $O(J + P + M)$ where $P$ is players and $M$ is move history size.

### Rapid-Fire Q&A
- **Q1: How do you test a random dice game deterministically?**  
  *A:* Inject `LoadedSequenceDice(List.of(...))` implementing `DiceStrategy` so tests exercise exact ladders, snakes, overshoot rejections, and 3-sixes forfeits reproducibly.
- **Q2: Why check `boardSize` with `ExactRollWinRule` BEFORE resolving jumps?**  
  *A:* If a player at 98 rolls 4 on a 100-cell board, `ExactRollWinRule` keeps them at 98; we should not re-trigger a snake/ladder sitting at 98 when the player didn't move! Checking `if (target == current)` skips jump resolution cleanly.
- **Q3: How would you add "need to roll 6 to enter the board from 0" or "land on opponent sends opponent to 0"?**  
  *A:* Extend `TurnPolicy` / `MoveRuleStrategy` with a pre-move eligibility check and post-move capture hook without modifying `Board` or `DiceStrategy`.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/93_snake_and_ladder
javac -d /tmp/lld_classes/93_snake_and_ladder /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/93_snake_and_ladder/SnakeAndLadderGame.java
java -cp /tmp/lld_classes/93_snake_and_ladder SnakeAndLadderGame
```
