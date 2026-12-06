import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class ChessGameSystem {

    // ==================== Enums & Exceptions ====================

    public enum Color {
        WHITE, BLACK;

        public Color opposite() {
            return this == WHITE ? BLACK : WHITE;
        }
    }

    public enum PieceType {
        KING, QUEEN, ROOK, BISHOP, KNIGHT, PAWN
    }

    public enum GameState {
        ACTIVE,
        CHECK,
        CHECKMATE,
        STALEMATE,
        RESIGNED
    }

    public enum MoveType {
        NORMAL,
        CAPTURE,
        CASTLING_KINGSIDE,
        CASTLING_QUEENSIDE,
        EN_PASSANT,
        PROMOTION
    }

    public static class InvalidMoveException extends RuntimeException {
        public InvalidMoveException(String message) {
            super(message);
        }
    }

    public static class InvalidGameStateException extends RuntimeException {
        public InvalidGameStateException(String message) {
            super(message);
        }
    }

    // ==================== Value Objects ====================

    public static final class Position {
        private final int row;
        private final int col;

        public Position(int row, int col) {
            if (!isValid(row, col)) {
                throw new IllegalArgumentException("Out of board bounds: (" + row + ", " + col + ")");
            }
            this.row = row;
            this.col = col;
        }

        public static boolean isValid(int row, int col) {
            return row >= 0 && row < 8 && col >= 0 && col < 8;
        }

        /**
         * Algebraic notation helper, e.g. "e2" -> (6, 4), "a8" -> (0, 0).
         */
        public static Position of(String algebraic) {
            if (algebraic == null || algebraic.length() != 2) {
                throw new IllegalArgumentException("Invalid algebraic square: " + algebraic);
            }
            char file = Character.toLowerCase(algebraic.charAt(0));
            char rank = algebraic.charAt(1);
            if (file < 'a' || file > 'h' || rank < '1' || rank > '8') {
                throw new IllegalArgumentException("Invalid algebraic square: " + algebraic);
            }
            int col = file - 'a';
            int row = 8 - (rank - '0');
            return new Position(row, col);
        }

        public int getRow() { return row; }
        public int getCol() { return col; }

        public String toAlgebraic() {
            return "" + (char) ('a' + col) + (8 - row);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Position other)) return false;
            return row == other.row && col == other.col;
        }

        @Override
        public int hashCode() {
            return 31 * row + col;
        }

        @Override
        public String toString() {
            return toAlgebraic();
        }
    }

    public static final class Move {
        private final Position from;
        private final Position to;
        private final PieceType promotionType;

        public Move(Position from, Position to) {
            this(from, to, null);
        }

        public Move(Position from, Position to, PieceType promotionType) {
            this.from = Objects.requireNonNull(from);
            this.to = Objects.requireNonNull(to);
            this.promotionType = promotionType;
        }

        public static Move of(String fromAlg, String toAlg) {
            return new Move(Position.of(fromAlg), Position.of(toAlg));
        }

        public static Move of(String fromAlg, String toAlg, PieceType promotionType) {
            return new Move(Position.of(fromAlg), Position.of(toAlg), promotionType);
        }

        public Position getFrom() { return from; }
        public Position getTo() { return to; }
        public PieceType getPromotionType() { return promotionType; }

        @Override
        public String toString() {
            return from + "->" + to + (promotionType != null ? "=" + promotionType : "");
        }
    }

    public static final class Player {
        private final String playerId;
        private final String name;
        private final Color color;

        public Player(String playerId, String name, Color color) {
            this.playerId = Objects.requireNonNull(playerId);
            this.name = Objects.requireNonNull(name);
            this.color = Objects.requireNonNull(color);
        }

        public String getPlayerId() { return playerId; }
        public String getName() { return name; }
        public Color getColor() { return color; }
    }

    public static final class MoveResult {
        private final Move move;
        private final MoveType moveType;
        private final GameState resultingState;
        private final Color nextTurn;

        public MoveResult(Move move, MoveType moveType, GameState resultingState, Color nextTurn) {
            this.move = move;
            this.moveType = moveType;
            this.resultingState = resultingState;
            this.nextTurn = nextTurn;
        }

        public Move getMove() { return move; }
        public MoveType getMoveType() { return moveType; }
        public GameState getResultingState() { return resultingState; }
        public Color getNextTurn() { return nextTurn; }
    }

    // ==================== Piece Hierarchy ====================

    public static abstract class Piece {
        private final Color color;
        private final PieceType type;
        private int moveCount = 0;

        protected Piece(Color color, PieceType type) {
            this.color = Objects.requireNonNull(color);
            this.type = Objects.requireNonNull(type);
        }

        public Color getColor() { return color; }
        public PieceType getType() { return type; }
        public int getMoveCount() { return moveCount; }
        public boolean hasMoved() { return moveCount > 0; }

        void incrementMoveCount() { moveCount++; }
        void decrementMoveCount() { if (moveCount > 0) moveCount--; }

        public abstract List<Position> getPseudoLegalTargets(
                Board board, Position from, boolean includeCastling);

        /**
         * Squares this piece actively attacks (differs from movement only for Pawn).
         */
        public List<Position> getAttackSquares(Board board, Position from) {
            return getPseudoLegalTargets(board, from, false);
        }

        protected List<Position> collectSlidingTargets(Board board, Position from, int[][] directions) {
            List<Position> targets = new ArrayList<>();
            for (int[] dir : directions) {
                int r = from.getRow() + dir[0];
                int c = from.getCol() + dir[1];
                while (Position.isValid(r, c)) {
                    Position pos = new Position(r, c);
                    Piece occupant = board.getPiece(pos);
                    if (occupant == null) {
                        targets.add(pos);
                    } else {
                        if (occupant.getColor() != getColor()) {
                            targets.add(pos);
                        }
                        break;
                    }
                    r += dir[0];
                    c += dir[1];
                }
            }
            return targets;
        }
    }

    public static class Rook extends Piece {
        private static final int[][] DIRS = {{-1, 0}, {1, 0}, {0, -1}, {0, 1}};

        public Rook(Color color) {
            super(color, PieceType.ROOK);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            return collectSlidingTargets(board, from, DIRS);
        }
    }

    public static class Bishop extends Piece {
        private static final int[][] DIRS = {{-1, -1}, {-1, 1}, {1, -1}, {1, 1}};

        public Bishop(Color color) {
            super(color, PieceType.BISHOP);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            return collectSlidingTargets(board, from, DIRS);
        }
    }

    public static class Queen extends Piece {
        private static final int[][] DIRS = {
                {-1, 0}, {1, 0}, {0, -1}, {0, 1},
                {-1, -1}, {-1, 1}, {1, -1}, {1, 1}
        };

        public Queen(Color color) {
            super(color, PieceType.QUEEN);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            return collectSlidingTargets(board, from, DIRS);
        }
    }

    public static class Knight extends Piece {
        private static final int[][] OFFSETS = {
                {-2, -1}, {-2, 1}, {-1, -2}, {-1, 2},
                {1, -2}, {1, 2}, {2, -1}, {2, 1}
        };

        public Knight(Color color) {
            super(color, PieceType.KNIGHT);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            List<Position> targets = new ArrayList<>();
            for (int[] off : OFFSETS) {
                int r = from.getRow() + off[0];
                int c = from.getCol() + off[1];
                if (Position.isValid(r, c)) {
                    Position pos = new Position(r, c);
                    Piece occupant = board.getPiece(pos);
                    if (occupant == null || occupant.getColor() != getColor()) {
                        targets.add(pos);
                    }
                }
            }
            return targets;
        }
    }

    public static class King extends Piece {
        private static final int[][] OFFSETS = {
                {-1, -1}, {-1, 0}, {-1, 1},
                {0, -1},           {0, 1},
                {1, -1},  {1, 0},  {1, 1}
        };

        public King(Color color) {
            super(color, PieceType.KING);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            List<Position> targets = new ArrayList<>();
            for (int[] off : OFFSETS) {
                int r = from.getRow() + off[0];
                int c = from.getCol() + off[1];
                if (Position.isValid(r, c)) {
                    Position pos = new Position(r, c);
                    Piece occupant = board.getPiece(pos);
                    if (occupant == null || occupant.getColor() != getColor()) {
                        targets.add(pos);
                    }
                }
            }

            if (includeCastling && !hasMoved()) {
                int homeRow = getColor() == Color.WHITE ? 7 : 0;
                if (from.getRow() == homeRow && from.getCol() == 4
                        && !board.isSquareAttackedBy(from, getColor().opposite())) {
                    // Kingside castling: rook at (homeRow, 7)
                    if (canCastleThrough(board, homeRow, 7, new int[]{5, 6})) {
                        targets.add(new Position(homeRow, 6));
                    }
                    // Queenside castling: rook at (homeRow, 0)
                    if (canCastleThrough(board, homeRow, 0, new int[]{3, 2}, new int[]{1})) {
                        targets.add(new Position(homeRow, 2));
                    }
                }
            }
            return targets;
        }

        private boolean canCastleThrough(Board board, int row, int rookCol, int[] kingPathCols, int... extraEmptyCols) {
            Piece corner = board.getPiece(new Position(row, rookCol));
            if (!(corner instanceof Rook) || corner.getColor() != getColor() || corner.hasMoved()) {
                return false;
            }
            for (int c : extraEmptyCols) {
                if (board.getPiece(new Position(row, c)) != null) {
                    return false;
                }
            }
            Color enemy = getColor().opposite();
            for (int c : kingPathCols) {
                Position sq = new Position(row, c);
                if (board.getPiece(sq) != null || board.isSquareAttackedBy(sq, enemy)) {
                    return false;
                }
            }
            return true;
        }
    }

    public static class Pawn extends Piece {
        public Pawn(Color color) {
            super(color, PieceType.PAWN);
        }

        @Override
        public List<Position> getPseudoLegalTargets(Board board, Position from, boolean includeCastling) {
            List<Position> targets = new ArrayList<>();
            int dir = getColor() == Color.WHITE ? -1 : 1;
            int startRow = getColor() == Color.WHITE ? 6 : 1;

            int oneStepRow = from.getRow() + dir;
            if (Position.isValid(oneStepRow, from.getCol())) {
                Position oneStep = new Position(oneStepRow, from.getCol());
                if (board.getPiece(oneStep) == null) {
                    targets.add(oneStep);
                    if (from.getRow() == startRow) {
                        int twoStepRow = from.getRow() + 2 * dir;
                        Position twoStep = new Position(twoStepRow, from.getCol());
                        if (board.getPiece(twoStep) == null) {
                            targets.add(twoStep);
                        }
                    }
                }
            }

            // Diagonal captures & En Passant
            for (int dc : new int[]{-1, 1}) {
                int nr = from.getRow() + dir;
                int nc = from.getCol() + dc;
                if (Position.isValid(nr, nc)) {
                    Position diag = new Position(nr, nc);
                    Piece occupant = board.getPiece(diag);
                    if (occupant != null && occupant.getColor() != getColor()) {
                        targets.add(diag);
                    } else if (diag.equals(board.getEnPassantTarget())) {
                        // Adjacent enemy pawn must sit on (from.row, nc)
                        Piece epPawn = board.getPiece(new Position(from.getRow(), nc));
                        if (epPawn instanceof Pawn && epPawn.getColor() != getColor()) {
                            targets.add(diag);
                        }
                    }
                }
            }
            return targets;
        }

        @Override
        public List<Position> getAttackSquares(Board board, Position from) {
            List<Position> attacks = new ArrayList<>(2);
            int dir = getColor() == Color.WHITE ? -1 : 1;
            int nr = from.getRow() + dir;
            for (int dc : new int[]{-1, 1}) {
                int nc = from.getCol() + dc;
                if (Position.isValid(nr, nc)) {
                    attacks.add(new Position(nr, nc));
                }
            }
            return attacks;
        }
    }

    // ==================== Board & Cell ====================

    public static final class Cell {
        private final Position position;
        private Piece piece;

        public Cell(Position position) {
            this.position = position;
        }

        public Position getPosition() { return position; }
        public Piece getPiece() { return piece; }
        void setPiece(Piece piece) { this.piece = piece; }
    }

    public static final class Board {
        private final Cell[][] cells = new Cell[8][8];
        private Position enPassantTarget;

        private Board() {
            for (int r = 0; r < 8; r++) {
                for (int c = 0; c < 8; c++) {
                    cells[r][c] = new Cell(new Position(r, c));
                }
            }
        }

        public static Board empty() {
            return new Board();
        }

        public static Board standardSetup() {
            Board b = new Board();
            // Black back rank (row 0) & pawns (row 1)
            b.placeBackRank(0, Color.BLACK);
            for (int c = 0; c < 8; c++) {
                b.setPiece(new Position(1, c), new Pawn(Color.BLACK));
            }
            // White back rank (row 7) & pawns (row 6)
            b.placeBackRank(7, Color.WHITE);
            for (int c = 0; c < 8; c++) {
                b.setPiece(new Position(6, c), new Pawn(Color.WHITE));
            }
            return b;
        }

        private void placeBackRank(int row, Color color) {
            setPiece(new Position(row, 0), new Rook(color));
            setPiece(new Position(row, 1), new Knight(color));
            setPiece(new Position(row, 2), new Bishop(color));
            setPiece(new Position(row, 3), new Queen(color));
            setPiece(new Position(row, 4), new King(color));
            setPiece(new Position(row, 5), new Bishop(color));
            setPiece(new Position(row, 6), new Knight(color));
            setPiece(new Position(row, 7), new Rook(color));
        }

        public Piece getPiece(Position pos) {
            return cells[pos.getRow()][pos.getCol()].getPiece();
        }

        public void setPiece(Position pos, Piece piece) {
            cells[pos.getRow()][pos.getCol()].setPiece(piece);
        }

        public Position getEnPassantTarget() {
            return enPassantTarget;
        }

        void setEnPassantTarget(Position enPassantTarget) {
            this.enPassantTarget = enPassantTarget;
        }

        public Position findKing(Color color) {
            for (int r = 0; r < 8; r++) {
                for (int c = 0; c < 8; c++) {
                    Piece p = cells[r][c].getPiece();
                    if (p instanceof King && p.getColor() == color) {
                        return cells[r][c].getPosition();
                    }
                }
            }
            return null;
        }

        public boolean isSquareAttackedBy(Position square, Color attackerColor) {
            for (int r = 0; r < 8; r++) {
                for (int c = 0; c < 8; c++) {
                    Piece p = cells[r][c].getPiece();
                    if (p != null && p.getColor() == attackerColor) {
                        Position from = cells[r][c].getPosition();
                        if (p.getAttackSquares(this, from).contains(square)) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }

        public boolean isInCheck(Color color) {
            Position kingPos = findKing(color);
            return kingPos != null && isSquareAttackedBy(kingPos, color.opposite());
        }
    }

    // ==================== Command Pattern: Reversible MoveCommand ====================

    public static final class MoveCommand {
        private final Move move;
        private final MoveType moveType;
        private final Piece movedPiece;
        private final Piece capturedPiece;
        private final Position capturedPos;
        private final Piece promotedPiece;
        private final Position rookFrom;
        private final Position rookTo;
        private final Piece rookPiece;
        private final Position prevEnPassantTarget;
        private final Position nextEnPassantTarget;
        private final Color prevTurn;
        private final GameState prevGameState;

        private MoveCommand(
                Move move,
                MoveType moveType,
                Piece movedPiece,
                Piece capturedPiece,
                Position capturedPos,
                Piece promotedPiece,
                Position rookFrom,
                Position rookTo,
                Piece rookPiece,
                Position prevEnPassantTarget,
                Position nextEnPassantTarget,
                Color prevTurn,
                GameState prevGameState) {
            this.move = move;
            this.moveType = moveType;
            this.movedPiece = movedPiece;
            this.capturedPiece = capturedPiece;
            this.capturedPos = capturedPos;
            this.promotedPiece = promotedPiece;
            this.rookFrom = rookFrom;
            this.rookTo = rookTo;
            this.rookPiece = rookPiece;
            this.prevEnPassantTarget = prevEnPassantTarget;
            this.nextEnPassantTarget = nextEnPassantTarget;
            this.prevTurn = prevTurn;
            this.prevGameState = prevGameState;
        }

        public static MoveCommand create(Board board, Move move, Color turn, GameState prevState) {
            Position from = move.getFrom();
            Position to = move.getTo();
            Piece piece = board.getPiece(from);
            Piece target = board.getPiece(to);
            Position prevEp = board.getEnPassantTarget();

            MoveType type = target != null ? MoveType.CAPTURE : MoveType.NORMAL;
            Piece captured = target;
            Position capturedPos = target != null ? to : null;
            Piece promoted = null;
            Position rFrom = null;
            Position rTo = null;
            Piece rPiece = null;
            Position nextEp = null;

            // Castling detection
            if (piece instanceof King && Math.abs(to.getCol() - from.getCol()) == 2) {
                int row = from.getRow();
                if (to.getCol() == 6) {
                    type = MoveType.CASTLING_KINGSIDE;
                    rFrom = new Position(row, 7);
                    rTo = new Position(row, 5);
                } else {
                    type = MoveType.CASTLING_QUEENSIDE;
                    rFrom = new Position(row, 0);
                    rTo = new Position(row, 3);
                }
                rPiece = board.getPiece(rFrom);
            }

            // Pawn special behaviors: En Passant, Double Push, Promotion
            if (piece instanceof Pawn) {
                if (to.equals(prevEp) && target == null) {
                    type = MoveType.EN_PASSANT;
                    capturedPos = new Position(from.getRow(), to.getCol());
                    captured = board.getPiece(capturedPos);
                } else if (Math.abs(to.getRow() - from.getRow()) == 2) {
                    nextEp = new Position((from.getRow() + to.getRow()) / 2, from.getCol());
                }

                int promoRow = piece.getColor() == Color.WHITE ? 0 : 7;
                if (to.getRow() == promoRow) {
                    type = MoveType.PROMOTION;
                    PieceType promoType = move.getPromotionType() != null ? move.getPromotionType() : PieceType.QUEEN;
                    promoted = createPromotedPiece(piece.getColor(), promoType);
                }
            }

            return new MoveCommand(
                    move, type, piece, captured, capturedPos, promoted,
                    rFrom, rTo, rPiece, prevEp, nextEp, turn, prevState);
        }

        private static Piece createPromotedPiece(Color color, PieceType type) {
            return switch (type) {
                case QUEEN -> new Queen(color);
                case ROOK -> new Rook(color);
                case BISHOP -> new Bishop(color);
                case KNIGHT -> new Knight(color);
                case KING, PAWN -> throw new InvalidMoveException("Cannot promote pawn to " + type);
            };
        }

        public void execute(Board board) {
            board.setPiece(move.getFrom(), null);
            if (capturedPos != null && !capturedPos.equals(move.getTo())) {
                board.setPiece(capturedPos, null);
            }
            Piece arriving = promotedPiece != null ? promotedPiece : movedPiece;
            board.setPiece(move.getTo(), arriving);
            movedPiece.incrementMoveCount();
            if (promotedPiece != null) {
                promotedPiece.incrementMoveCount();
            }

            if (rookPiece != null) {
                board.setPiece(rookFrom, null);
                board.setPiece(rookTo, rookPiece);
                rookPiece.incrementMoveCount();
            }
            board.setEnPassantTarget(nextEnPassantTarget);
        }

        public void undo(Board board) {
            board.setEnPassantTarget(prevEnPassantTarget);
            if (rookPiece != null) {
                board.setPiece(rookTo, null);
                board.setPiece(rookFrom, rookPiece);
                rookPiece.decrementMoveCount();
            }

            if (promotedPiece != null) {
                promotedPiece.decrementMoveCount();
            }
            movedPiece.decrementMoveCount();
            board.setPiece(move.getTo(), null);
            board.setPiece(move.getFrom(), movedPiece);
            if (capturedPiece != null && capturedPos != null) {
                board.setPiece(capturedPos, capturedPiece);
            }
        }

        public Move getMove() { return move; }
        public MoveType getMoveType() { return moveType; }
        public Color getPrevTurn() { return prevTurn; }
        public GameState getPrevGameState() { return prevGameState; }
    }

    // ==================== ChessGame Coordinator ====================

    public static class ChessGame {
        private final Board board;
        private final Player whitePlayer;
        private final Player blackPlayer;
        private Color currentTurn;
        private GameState state;
        private Color winner;
        private final Deque<MoveCommand> history = new ArrayDeque<>();
        private final ReentrantLock lock = new ReentrantLock();

        public ChessGame(Player whitePlayer, Player blackPlayer) {
            this(Board.standardSetup(), whitePlayer, blackPlayer, Color.WHITE);
        }

        public ChessGame(Board customBoard, Player whitePlayer, Player blackPlayer, Color startingTurn) {
            this.board = Objects.requireNonNull(customBoard);
            this.whitePlayer = Objects.requireNonNull(whitePlayer);
            this.blackPlayer = Objects.requireNonNull(blackPlayer);
            if (whitePlayer.getColor() != Color.WHITE || blackPlayer.getColor() != Color.BLACK) {
                throw new IllegalArgumentException("Players must match WHITE and BLACK colors");
            }
            this.currentTurn = Objects.requireNonNull(startingTurn);
            this.state = board.isInCheck(startingTurn) ? GameState.CHECK : GameState.ACTIVE;
            evaluateInitialTerminalState();
        }

        private void evaluateInitialTerminalState() {
            if (!hasAnyLegalMoveUnsafe(currentTurn)) {
                if (board.isInCheck(currentTurn)) {
                    state = GameState.CHECKMATE;
                    winner = currentTurn.opposite();
                } else {
                    state = GameState.STALEMATE;
                }
            }
        }

        public GameState getState() {
            lock.lock();
            try { return state; } finally { lock.unlock(); }
        }

        public Color getCurrentTurn() {
            lock.lock();
            try { return currentTurn; } finally { lock.unlock(); }
        }

        public Color getWinner() {
            lock.lock();
            try { return winner; } finally { lock.unlock(); }
        }

        public Board getBoard() {
            return board;
        }

        public int getMoveHistorySize() {
            lock.lock();
            try { return history.size(); } finally { lock.unlock(); }
        }

        public List<Move> getLegalMovesFor(Position from) {
            lock.lock();
            try {
                Piece piece = board.getPiece(from);
                if (piece == null || piece.getColor() != currentTurn || isTerminalStateUnsafe()) {
                    return Collections.emptyList();
                }
                return computeLegalMovesForPieceUnsafe(from, piece);
            } finally {
                lock.unlock();
            }
        }

        public MoveResult makeMove(Move move) {
            Objects.requireNonNull(move);
            lock.lock();
            try {
                if (isTerminalStateUnsafe()) {
                    throw new InvalidGameStateException("Game is already over in state " + state);
                }

                Piece piece = board.getPiece(move.getFrom());
                if (piece == null) {
                    throw new InvalidMoveException("No piece at " + move.getFrom());
                }
                if (piece.getColor() != currentTurn) {
                    throw new InvalidMoveException("It is " + currentTurn + "'s turn, not " + piece.getColor() + "'s");
                }

                List<Position> pseudoTargets = piece.getPseudoLegalTargets(board, move.getFrom(), true);
                if (!pseudoTargets.contains(move.getTo())) {
                    throw new InvalidMoveException("Illegal move geometry for " + piece.getType() + ": " + move);
                }

                // Validate promotion specification if pawn reaches back rank
                if (piece instanceof Pawn) {
                    int promoRow = piece.getColor() == Color.WHITE ? 0 : 7;
                    if (move.getTo().getRow() == promoRow && move.getPromotionType() != null
                            && (move.getPromotionType() == PieceType.KING || move.getPromotionType() == PieceType.PAWN)) {
                        throw new InvalidMoveException("Invalid promotion piece: " + move.getPromotionType());
                    }
                }

                MoveCommand cmd = MoveCommand.create(board, move, currentTurn, state);
                cmd.execute(board);

                if (board.isInCheck(currentTurn)) {
                    cmd.undo(board);
                    throw new InvalidMoveException("Move leaves " + currentTurn + " king in check: " + move);
                }

                history.push(cmd);
                Color nextTurn = currentTurn.opposite();
                currentTurn = nextTurn;

                boolean opponentInCheck = board.isInCheck(nextTurn);
                boolean opponentHasMoves = hasAnyLegalMoveUnsafe(nextTurn);
                if (!opponentHasMoves) {
                    if (opponentInCheck) {
                        state = GameState.CHECKMATE;
                        winner = cmd.getPrevTurn();
                    } else {
                        state = GameState.STALEMATE;
                        winner = null;
                    }
                } else {
                    state = opponentInCheck ? GameState.CHECK : GameState.ACTIVE;
                }

                return new MoveResult(move, cmd.getMoveType(), state, currentTurn);
            } finally {
                lock.unlock();
            }
        }

        public void undoLastMove() {
            lock.lock();
            try {
                if (history.isEmpty()) {
                    throw new InvalidGameStateException("No moves to undo");
                }
                MoveCommand cmd = history.pop();
                cmd.undo(board);
                currentTurn = cmd.getPrevTurn();
                state = cmd.getPrevGameState();
                winner = null;
            } finally {
                lock.unlock();
            }
        }

        public void resign(Color playerColor) {
            lock.lock();
            try {
                if (isTerminalStateUnsafe()) {
                    throw new InvalidGameStateException("Game already ended in state " + state);
                }
                state = GameState.RESIGNED;
                winner = playerColor.opposite();
            } finally {
                lock.unlock();
            }
        }

        private boolean isTerminalStateUnsafe() {
            return state == GameState.CHECKMATE || state == GameState.STALEMATE || state == GameState.RESIGNED;
        }

        private List<Move> computeLegalMovesForPieceUnsafe(Position from, Piece piece) {
            List<Move> legal = new ArrayList<>();
            for (Position target : piece.getPseudoLegalTargets(board, from, true)) {
                PieceType promo = null;
                if (piece instanceof Pawn) {
                    int promoRow = piece.getColor() == Color.WHITE ? 0 : 7;
                    if (target.getRow() == promoRow) {
                        promo = PieceType.QUEEN;
                    }
                }
                Move candidate = new Move(from, target, promo);
                MoveCommand cmd = MoveCommand.create(board, candidate, piece.getColor(), state);
                cmd.execute(board);
                boolean leavesInCheck = board.isInCheck(piece.getColor());
                cmd.undo(board);
                if (!leavesInCheck) {
                    legal.add(candidate);
                }
            }
            return legal;
        }

        private boolean hasAnyLegalMoveUnsafe(Color color) {
            for (int r = 0; r < 8; r++) {
                for (int c = 0; c < 8; c++) {
                    Position pos = new Position(r, c);
                    Piece p = board.getPiece(pos);
                    if (p != null && p.getColor() == color) {
                        if (!computeLegalMovesForPieceUnsafe(pos, p).isEmpty()) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    private static ChessGame newStandardGame() {
        return new ChessGame(
                new Player("W", "White", Color.WHITE),
                new Player("B", "Black", Color.BLACK));
    }

    public static void main(String[] args) throws Exception {
        testFoolsMateCheckmateAndUndo();
        testSelfCheckPinPrevention();
        testCastlingRulesAndUndoRights();
        testEnPassantAndExpiry();
        testPawnPromotionAndUndo();
        testStalemateDetection();
        testConcurrentMoveSerialization();
        System.out.println("ALL ChessGameSystem TESTS PASSED!");
    }

    private static void testFoolsMateCheckmateAndUndo() {
        ChessGame game = newStandardGame();
        check(game.makeMove(Move.of("f2", "f3")).getResultingState() == GameState.ACTIVE, "1. f3 active");
        check(game.makeMove(Move.of("e7", "e5")).getResultingState() == GameState.ACTIVE, "1... e5 active");
        check(game.makeMove(Move.of("g2", "g4")).getResultingState() == GameState.ACTIVE, "2. g4 active");

        MoveResult mate = game.makeMove(Move.of("d8", "h4"));
        check(mate.getResultingState() == GameState.CHECKMATE, "2... Qh4# should be CHECKMATE");
        check(game.getWinner() == Color.BLACK, "Winner must be BLACK");

        // Move after checkmate rejected
        boolean threwAfterMate = false;
        try {
            game.makeMove(Move.of("a2", "a3"));
        } catch (InvalidGameStateException e) {
            threwAfterMate = true;
        }
        check(threwAfterMate, "Move after checkmate must throw");

        // Undo mate restores ACTIVE and allows White to play
        game.undoLastMove();
        check(game.getState() == GameState.ACTIVE, "Undo mate should restore ACTIVE");
        check(game.getWinner() == null, "Undo mate should clear winner");
        check(game.getCurrentTurn() == Color.BLACK, "Turn should revert to BLACK");
    }

    private static void testSelfCheckPinPrevention() {
        Board board = Board.empty();
        board.setPiece(Position.of("e1"), new King(Color.WHITE));
        board.setPiece(Position.of("e2"), new Rook(Color.WHITE)); // Pinned on e-file
        board.setPiece(Position.of("e8"), new Rook(Color.BLACK));
        board.setPiece(Position.of("a8"), new King(Color.BLACK));

        ChessGame game = new ChessGame(
                board,
                new Player("W", "White", Color.WHITE),
                new Player("B", "Black", Color.BLACK),
                Color.WHITE);

        // Moving pinned Rook off e-file (e2 -> d2) must throw InvalidMoveException
        boolean pinnedThrew = false;
        try {
            game.makeMove(Move.of("e2", "d2"));
        } catch (InvalidMoveException e) {
            pinnedThrew = true;
        }
        check(pinnedThrew, "Pinned rook cannot expose own king to check");

        // Moving pinned Rook along e-file (e2 -> e5) is legal
        MoveResult r = game.makeMove(Move.of("e2", "e5"));
        check(r.getResultingState() == GameState.ACTIVE, "Pinned rook can move along pin line");
    }

    private static void testCastlingRulesAndUndoRights() {
        Board board = Board.empty();
        board.setPiece(Position.of("e1"), new King(Color.WHITE));
        board.setPiece(Position.of("h1"), new Rook(Color.WHITE));
        board.setPiece(Position.of("a1"), new Rook(Color.WHITE));
        board.setPiece(Position.of("e8"), new King(Color.BLACK));
        board.setPiece(Position.of("f8"), new Rook(Color.BLACK)); // Attacks f1!

        ChessGame game = new ChessGame(
                board,
                new Player("W", "White", Color.WHITE),
                new Player("B", "Black", Color.BLACK),
                Color.WHITE);

        // Kingside castling e1->g1 blocked because f1 is attacked by Black rook on f8
        boolean kingsideBlocked = false;
        try {
            game.makeMove(Move.of("e1", "g1"));
        } catch (InvalidMoveException e) {
            kingsideBlocked = true;
        }
        check(kingsideBlocked, "Cannot castle through attacked square f1");

        // Queenside castling e1->c1 succeeds (b1, c1, d1 clear & safe)
        MoveResult castleRes = game.makeMove(Move.of("e1", "c1"));
        check(castleRes.getMoveType() == MoveType.CASTLING_QUEENSIDE, "Expected CASTLING_QUEENSIDE");
        check(board.getPiece(Position.of("c1")) instanceof King, "King should be on c1");
        check(board.getPiece(Position.of("d1")) instanceof Rook, "Rook should be on d1");

        // Undo castling restores King on e1 and Rook on a1 with moveCount == 0
        game.undoLastMove();
        check(board.getPiece(Position.of("e1")) instanceof King, "King restored to e1");
        check(board.getPiece(Position.of("a1")) instanceof Rook, "Rook restored to a1");
        check(!board.getPiece(Position.of("e1")).hasMoved(), "King moveCount restored to 0");
        check(!board.getPiece(Position.of("a1")).hasMoved(), "Rook moveCount restored to 0");

        // Can castle again after undo!
        check(game.makeMove(Move.of("e1", "c1")).getMoveType() == MoveType.CASTLING_QUEENSIDE,
                "Castling must remain legal after undo");
    }

    private static void testEnPassantAndExpiry() {
        ChessGame game = newStandardGame();
        game.makeMove(Move.of("e2", "e4"));
        game.makeMove(Move.of("a7", "a6"));
        game.makeMove(Move.of("e4", "e5"));
        game.makeMove(Move.of("d7", "d5")); // Double push sets EP target at d6

        check(Position.of("d6").equals(game.getBoard().getEnPassantTarget()), "EP target should be d6");

        // White captures en passant e5 -> d6
        MoveResult ep = game.makeMove(Move.of("e5", "d6"));
        check(ep.getMoveType() == MoveType.EN_PASSANT, "Expected EN_PASSANT");
        check(game.getBoard().getPiece(Position.of("d5")) == null, "Captured Black pawn on d5 must be removed");
        check(game.getBoard().getPiece(Position.of("d6")) instanceof Pawn, "White pawn should sit on d6");

        // Undo en passant restores Black pawn on d5 & EP target d6
        game.undoLastMove();
        check(game.getBoard().getPiece(Position.of("d5")) instanceof Pawn, "Black pawn restored to d5");
        check(game.getBoard().getPiece(Position.of("e5")) instanceof Pawn, "White pawn restored to e5");
        check(Position.of("d6").equals(game.getBoard().getEnPassantTarget()), "EP target restored to d6");

        // If White ignores EP and plays h2->h3, Black plays h7->h6, EP expires
        game.makeMove(Move.of("h2", "h3"));
        game.makeMove(Move.of("h7", "h6"));
        boolean expiredEpThrew = false;
        try {
            game.makeMove(Move.of("e5", "d6"));
        } catch (InvalidMoveException e) {
            expiredEpThrew = true;
        }
        check(expiredEpThrew, "En passant must expire if not taken immediately");
    }

    private static void testPawnPromotionAndUndo() {
        Board board = Board.empty();
        board.setPiece(Position.of("e1"), new King(Color.WHITE));
        board.setPiece(Position.of("h8"), new King(Color.BLACK));
        board.setPiece(Position.of("a7"), new Pawn(Color.WHITE));

        ChessGame game = new ChessGame(
                board,
                new Player("W", "White", Color.WHITE),
                new Player("B", "Black", Color.BLACK),
                Color.WHITE);

        MoveResult promo = game.makeMove(Move.of("a7", "a8", PieceType.KNIGHT));
        check(promo.getMoveType() == MoveType.PROMOTION, "Expected PROMOTION");
        check(board.getPiece(Position.of("a8")) instanceof Knight, "Pawn promoted to Knight");

        game.undoLastMove();
        check(board.getPiece(Position.of("a7")) instanceof Pawn, "Undo promotion must restore Pawn");
        check(board.getPiece(Position.of("a8")) == null, "a8 cleared after undo");
    }

    private static void testStalemateDetection() {
        // Black King on h8, White Queen on f7, White King on f6 -> Black to move has 0 legal moves and is NOT in check
        Board board = Board.empty();
        board.setPiece(Position.of("h8"), new King(Color.BLACK));
        board.setPiece(Position.of("f7"), new Queen(Color.WHITE));
        board.setPiece(Position.of("f6"), new King(Color.WHITE));

        ChessGame game = new ChessGame(
                board,
                new Player("W", "White", Color.WHITE),
                new Player("B", "Black", Color.BLACK),
                Color.BLACK);

        check(game.getState() == GameState.STALEMATE, "Expected STALEMATE, got " + game.getState());
        check(game.getWinner() == null, "Stalemate has no winner");
    }

    private static void testConcurrentMoveSerialization() throws Exception {
        ChessGame game = newStandardGame();
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger acceptedWhiteOpening = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                try {
                    // All 16 threads race to play White's opening 1. e4
                    game.makeMove(Move.of("e2", "e4"));
                    acceptedWhiteOpening.incrementAndGet();
                } catch (InvalidMoveException ignored) {
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get(5, TimeUnit.SECONDS);
        }
        pool.shutdown();

        check(acceptedWhiteOpening.get() == 1, "Only 1 thread can execute White's opening move e2->e4");
        check(game.getCurrentTurn() == Color.BLACK, "Turn must advance to BLACK");
        check(game.getMoveHistorySize() == 1, "Exactly 1 move in history");
    }
}
