# Chess Game — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Rule Completeness**: Should we implement full FIDE piece movement including special moves (castling, en passant, pawn promotion), check, checkmate, and stalemate? *(Yes — all special moves + self-check prevention.)*
2. **Board Initialization**: Standard 8x8 setup by default, plus custom/FEN-like position setup for testing endgames and stalemate? *(Yes — `Board.standardSetup()` and `Board.empty()` for composable setups.)*
3. **Undo / Move History**: Do we need reversible move history (`undo`)? *(Yes — implemented via the Command pattern, restoring castling rights, en passant targets, captured pieces, and promoted pawns.)*
4. **Concurrency**: Should a game session guard against simultaneous move submissions from multiple threads? *(Yes — `ReentrantLock` on `ChessGame`.)*

### Functional Requirements (FR)
- **FR1**: Standard 8x8 board with `King, Queen, Rook, Bishop, Knight, Pawn` pieces and alternating `WHITE` / `BLACK` turns.
- **FR2**: Full move validation: piece geometry, path obstruction (except Knight), friendly-fire prevention, and self-check prevention.
- **FR3**: Special moves: Kingside/Queenside Castling, En Passant capture (1-ply window), and Pawn Promotion (`QUEEN`, `ROOK`, `BISHOP`, `KNIGHT`).
- **FR4**: Game termination & status detection: `ACTIVE`, `CHECK`, `CHECKMATE`, `STALEMATE`, `RESIGNED`.
- **FR5**: Full `undoLastMove()` via `MoveCommand` history stack.

### Non-Functional Requirements (NFR) & Core Invariants
- **King Safety Invariant**: No player may end their turn with their own King in check.
- **No Infinite Recursion in Attack Checks**: Checking if a square is attacked during castling validation must NOT recursively evaluate castling on the enemy King.
- **Exact State Reversibility**: `undo()` restores `moveCount` on King/Rooks (preserving castling eligibility), `enPassantTarget`, and original `Pawn` before promotion.

---

## 2. Core Entities, Class Diagram & State Machine

```mermaid
classDiagram
    class ChessGame {
        -Board board
        -Player whitePlayer
        -Player blackPlayer
        -Color currentTurn
        -GameState state
        -Deque~MoveCommand~ history
        -ReentrantLock lock
        +makeMove(Move) MoveResult
        +undoLastMove() void
        +resign(Color) void
        +getLegalMovesFor(Position) List~Move~
    }

    class Board {
        -Cell[][] cells
        -Position enPassantTarget
        +getPiece(Position) Piece
        +setPiece(Position, Piece)
        +findKing(Color) Position
        +isSquareAttackedBy(Position, Color) boolean
        +isInCheck(Color) boolean
    }

    class Cell {
        -Position position
        -Piece piece
    }

    class Piece {
        <<abstract>>
        -Color color
        -PieceType type
        -int moveCount
        +getPseudoLegalTargets(Board, Position, boolean includeCastling) List~Position~
    }

    class King
    class Queen
    class Rook
    class Bishop
    class Knight
    class Pawn

    class MoveCommand {
        -Move move
        -Piece movedPiece
        -Piece capturedPiece
        -Position capturedPos
        -Position prevEnPassantTarget
        -GameState prevState
        +execute(Board)
        +undo(Board)
    }

    ChessGame *-- Board
    ChessGame o-- MoveCommand
    Board "1" *-- "64" Cell
    Cell o-- Piece
    Piece <|-- King
    Piece <|-- Queen
    Piece <|-- Rook
    Piece <|-- Bishop
    Piece <|-- Knight
    Piece <|-- Pawn
```

### Game State Machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "Standard setup (White to move)"
    ACTIVE --> CHECK : "Opponent king attacked, >= 1 legal reply"
    ACTIVE --> CHECKMATE : "Opponent king attacked, 0 legal replies"
    ACTIVE --> STALEMATE : "Opponent king NOT attacked, 0 legal replies"
    CHECK --> ACTIVE : "Escaped check, opponent not in check"
    CHECK --> CHECK : "Escaped check while delivering counter-check"
    CHECK --> CHECKMATE : "Delivered checkmate"
    CHECK --> STALEMATE : "Delivered stalemate"
    ACTIVE --> RESIGNED : "resign(color)"
    CHECK --> RESIGNED : "resign(color)"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Command Pattern** | `MoveCommand` encapsulating `execute(Board)` and `undo(Board)` | Captures all side effects of a chess move (en passant capture square $\neq$ destination square, castling rook shift, promotion replacement, `moveCount`, `enPassantTarget`) as an atomic, reversible unit. |
| **Template / Polymorphism (LSP & OCP)** | Abstract `Piece` hierarchy (`King, Queen, Rook, Bishop, Knight, Pawn`) sharing sliding-ray helpers | `Board` and `ChessGame` interact uniformly with `Piece` without `switch (piece.type)` chains for movement geometry. |
| **Single Responsibility (SRP)** | `Piece` handles pseudo-legal geometry; `Board` handles spatial queries (`isSquareAttackedBy`); `ChessGame` handles turn rules, self-check filtering, and checkmate/stalemate state | Clean separation between piece movement rules and global game rules. |
| **Value Objects** | Immutable `Position` (with algebraic parsing `"e2"`) and `Move` | Eliminates raw `(int, int)` coordinate mix-ups and simplifies tests. |

---

## 4. Thread Safety, Concurrency & Edge-Case Handling

1. **Game Session Serialization**:
   - `ChessGame` uses a `ReentrantLock` across `makeMove`, `undoLastMove`, `resign`, and `getLegalMovesFor` so two threads (e.g., player double-click or network retry) cannot interleave board mutations or double-apply a turn.
2. **Preventing Infinite Recursion (`King` vs `isSquareAttackedBy`)**:
   - `isSquareAttackedBy(sq, attacker)` calls `piece.getPseudoLegalTargets(board, pos, false)` with `includeCastling = false`. Otherwise, validating White's castling would ask if `f1` is attacked by Black's King, which if Black's King checked castling would ask if White attacks `f8`, causing a `StackOverflowError`.
3. **Pawn Attack vs Push Asymmetry**:
   - A Pawn attacks diagonally even when empty/occupied, and does **not** attack straight ahead. `isSquareAttackedBy` explicitly inspects diagonal pawn capture squares for `Pawn` (or `getAttackTargets`) so a King cannot step onto a square diagonally in front of an enemy pawn even if that square is currently empty!
4. **Simulating Moves Without Cloning the Entire Board**:
   - Instead of deep-cloning 64 `Cell` objects for every candidate move during checkmate/stalemate search, we execute a lightweight `MoveCommand` on the live `Board`, test `!board.isInCheck(color)`, and immediately `undo(board)`. Zero heap allocation per simulation!

---

## 5. Extensibility & Trade-offs

| Decision | Chosen Approach | Alternative | Trade-off |
|---|---|---|---|
| **Legality Simulation** | In-place `MoveCommand.execute` + `undo` | Deep-copy `Board` per candidate move | Zero GC pressure during checkmate detection (scanning ~30–40 pseudo-legal moves per ply), provided caller holds `gameLock`. |
| **Board Representation** | OO `Cell[8][8]` + `Piece` objects | 64-bit Bitboards (`long`) | `Cell[8][8]` + `Piece` hierarchy is ideal for OOP LLD interviews (SOLID, polymorphism); bitboards are preferred for high-NPS chess engines (Stockfish). |
| **Draw Detection** | Stalemate + Resignation implemented | 50-move rule & Threefold Repetition | Can be added cleanly by storing Zobrist hash / half-move clock inside `MoveCommand`. |

---

## 6. Complexity Analysis & Interview Rapid-Fire Q&A

- **Time Complexity**:
  - `isSquareAttackedBy`: $O(1)$ (at most 64 cells / 8 rays + 8 knight offsets).
  - `makeMove`: $O(P \cdot M_{\text{avg}})$ where $P \le 16$ opponent pieces and $M_{\text{avg}} \approx 3$–$8$ candidate moves checked for `hasAnyLegalMove` -> strictly bounded $O(1)$ on fixed $8 \times 8$ board!
- **Space Complexity**: $O(64 + T)$ where $T$ is number of plies stored in `Deque<MoveCommand>`.

### Rapid-Fire Q&A
- **Q1: Why store `moveCount` instead of `boolean hasMoved` on `Piece`?**  
  *A:* If a Rook moves once (`hasMoved = true`) and then the move is undone, a boolean cannot distinguish whether it had moved earlier in the game. Incrementing/decrementing `moveCount` guarantees `moveCount == 0` after undoing its first move.
- **Q2: How does `Pawn` promotion work with `undo`?**  
  *A:* `MoveCommand` keeps a reference to the original `Pawn` (`movedPiece`) and replaces the board cell with the promoted `Piece` on `execute()`, then puts the original `Pawn` back at `from` on `undo()`.
- **Q3: How do you distinguish Checkmate from Stalemate?**  
  *A:* Both have zero legal moves for the side to move. If `board.isInCheck(sideToMove)` is true -> `CHECKMATE`; otherwise -> `STALEMATE`.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/92_chess_game
javac -d /tmp/lld_classes/92_chess_game /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/92_chess_game/ChessGameSystem.java
java -cp /tmp/lld_classes/92_chess_game ChessGameSystem
```
