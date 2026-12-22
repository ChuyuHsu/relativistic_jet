-- TOOL-BOARD-DOC-MERGED-CLAIM：審查認領欄。PATCH /api/cards/<id> {reviewer:<串名>,actor} 只在審查中（reviewing）時認領；{reviewer:null} 放手；被放行／退回／重送時自動清空這兩欄。
ALTER TABLE cards ADD COLUMN reviewer TEXT;
ALTER TABLE cards ADD COLUMN reviewer_at INTEGER;
