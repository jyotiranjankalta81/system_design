# Tic-Tac-Toe ($N \times N$) — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Board Dimensions**: Fixed $3 \times 3$ or arbitrary $N \times N$? *(Arbitrary $N \times N$ with $N \ge 3$, defaulting to $3 \times 3$.)*
2. **Win Condition**: Standard $N$-in-a-row (row, column, main diagonal, or anti-diagonal) in $O(1)$ per move? *(Yes — incremental counters give $O(1)$ win & draw checks.)*
3. **Player Types**: Human vs Human, Human vs Bot, or Bot vs Bot? *(Both `HUMAN` and `BOT` via pluggable `BotMoveStrategy`.)*
4. **Undo Support**: Should players be able to undo moves? *(Yes — Command stack restoring board cell, $O(1)$ counters, turn, and game state.)*
5. **Concurrency**: What if two threads submit moves simultaneously to the same game? *(Protected by per-session `ReentrantLock`.)*

### Functional Requirements (FR)
- **FR1**: Initialize an $N \times N$ board with two players (`X` and `O`), each `HUMAN` or `BOT`.
- **FR2**: Validate moves (bounds, empty cell, active game state, correct turn).
- **FR3**: Detect win and draw in $O(1)$ time per move.
- **FR4**: Support `BOT` turns via `RandomBotStrategy` and `SmartWinningBlockingBotStrategy` (win-first, block-second, heuristic fallback).
- **FR5**: Support `undoLastMove()` cleanly restoring incremental win counters.

### Non-Functional Requirements (NFR) & Core Invariants
- **$O(1)$ Win/Draw Complexity**: Never scan the entire $N \times N$ board on `placeMove`.
- **Encapsulation**: Bots receive a read-only `BoardView` so a buggy or untrusted `BotMoveStrategy` cannot mutate board state directly.
- **Thread Safety**: Concurrent move attempts on the same session are serialized safely.

---

## 2. Core Entities, Class Diagram & State Machine

```mermaid
classDiagram
    class TicTacToeSession {
        -String gameId
        -Board board
        -Player[] players
        -int currentIdx
        -GameStatus status
        -Player winner
        -Deque~MoveCommand~ history
        -ReentrantLock lock
        +placeMove(Player, int row, int col) MoveOutcome
        +playBotTurn() MoveOutcome
        +undoLastMove() void
    }

    class BoardView {
        <<interface>>
        +getSize() int
        +getCell(int row, int col) Symbol
        +wouldWinIfPlaced(int row, int col, Symbol) boolean
    }

    class Board {
        -int size
        -Symbol[][] grid
        -int[][] rowCount
        -int[][] colCount
        -int[] diagCount
        -int[] antiDiagCount
        -int moveCount
        +place(int row, int col, Symbol) boolean
        +remove(int row, int col, Symbol) void
        +isFull() boolean
    }

    class Player {
        -String playerId
        -String name
        -Symbol symbol
        -PlayerType type
        -BotMoveStrategy botStrategy
    }

    class BotMoveStrategy {
        <<interface>>
        +chooseMove(BoardView, Symbol botSymbol, Symbol opponentSymbol) Position
    }

    class MoveCommand {
        -int row
        -int col
        -Symbol symbol
        -int prevPlayerIdx
        -GameStatus prevStatus
    }

    BoardView <|.. Board
    TicTacToeSession *-- Board
    TicTacToeSession o-- Player
    TicTacToeSession o-- MoveCommand
    Player --> BotMoveStrategy
```

### Game State Machine

```mermaid
stateDiagram-v2
    [*] --> IN_PROGRESS : "N x N board created"
    IN_PROGRESS --> WON : "row/col/diag/antiDiag counter reaches N"
    IN_PROGRESS --> DRAW : "moveCount == N*N and no winner"
    WON --> IN_PROGRESS : "undoLastMove()"
    DRAW --> IN_PROGRESS : "undoLastMove()"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Strategy Pattern** | `BotMoveStrategy` (`RandomBotStrategy`, `SmartWinningBlockingBotStrategy`, extensible to Minimax) | Swap AI difficulty at runtime or per player without changing `TicTacToeSession` or `Board`. |
| **Command Pattern** | `MoveCommand` pushed onto `Deque<MoveCommand>` | Encapsulates `(row, col, symbol, prevPlayerIdx, prevStatus)` so `undoLastMove()` reverses both the grid cell and the $O(1)$ counters atomically. |
| **Interface Segregation (ISP)** | `BoardView` exposes only read/query methods to `BotMoveStrategy` | Prevents strategies from mutating `Board` internals directly. |
| **Single Responsibility (SRP)** | `Board` manages grid & $O(1)$ counters; `TicTacToeSession` manages turns, locks, and history; `TicTacToeManager` manages multiple games | Clear separation of concerns. |

---

## 4. $O(1)$ Incremental Win Detection & Concurrency

1. **How $O(1)$ Win Detection Works**:
   - Allocate per-player (`p` $\in \{0, 1\}$ for `X`, `O`):
     - `rowCount[2][N]`, `colCount[2][N]`, `diagCount[2]`, `antiDiagCount[2]`.
   - When player `p` places at `(r, c)`:
     - Increment `rowCount[p][r]` and `colCount[p][c]`.
     - If `r == c`, increment `diagCount[p]`.
     - If `r + c == N - 1`, increment `antiDiagCount[p]`.
     - Increment `moveCount`.
   - Player `p` wins iff any updated counter equals `N` — checked in **4 integer comparisons**, completely independent of `N`!
   - If not won and `moveCount == N * N`, the game is a `DRAW` in $O(1)$.
2. **Thread Safety**:
   - `TicTacToeSession` guards every state transition (`placeMove`, `playBotTurn`, `undoLastMove`, `getStatus`) with `ReentrantLock`.
   - In a race where 10 threads try to play `(1, 1)` simultaneously, exactly 1 succeeds and the remaining 9 receive `InvalidMoveException` (either cell occupied or wrong turn).

---

## 5. Extensibility & Trade-offs

| Decision | Chosen Approach | Alternative | Trade-off |
|---|---|---|---|
| **Win Detection** | Incremental $O(1)$ row/col/diag counters | Full $O(N^2)$ board scan on every move | $O(1)$ check scales effortlessly to $100 \times 100$ boards using only $O(N)$ extra memory. |
| **Bot Intelligence** | `SmartWinningBlockingBotStrategy` ($O(N^2)$) | Alpha-Beta Minimax ($O(b^d)$) | Minimax is optimal for $3 \times 3$ but explodes combinatorially for $4 \times 4$ and $5 \times 5$; `SmartWinningBlockingBotStrategy` scales cleanly to any $N$ in microseconds, and Minimax can be plugged in via `BotMoveStrategy` for $3 \times 3$. |
| **K-in-a-row on $N \times N$** | Win length $= N$ | Win length $K < N$ (Gomoku-style) | For $K < N$, counters generalize to sliding window / 4-direction line expansion around `(r, c)` in $O(K)$. |

---

## 6. Complexity Analysis & Interview Rapid-Fire Q&A

- **Time Complexity**:
  - `placeMove`: $O(1)$.
  - `undoLastMove`: $O(1)$.
  - `SmartWinningBlockingBotStrategy.chooseMove`: $O(N^2)$ using $O(1)$ `wouldWinIfPlaced` per empty cell.
- **Space Complexity**: $O(N^2)$ for grid + $O(N)$ for counters + $O(M)$ for undo stack ($M \le N^2$).

### Rapid-Fire Q&A
- **Q1: Why must `undoLastMove` also decrement the counters?**  
  *A:* If `(r, c)` is cleared from the grid without decrementing `rowCount[p][r]`, `colCount[p][c]`, etc., a subsequent move in that row would trigger a false win!
- **Q2: What happens on the anti-diagonal when $N = 3$ vs $N = 4$?**  
  *A:* Condition `r + c == N - 1` holds universally for any $N \times N$ matrix, and the center cell on odd $N$ satisfies both `r == c` and `r + c == N - 1`, updating both diagonal counters accurately.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/94_tic_tac_toe
javac -d /tmp/lld_classes/94_tic_tac_toe /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/94_tic_tac_toe/TicTacToeGame.java
java -cp /tmp/lld_classes/94_tic_tac_toe TicTacToeGame
```
