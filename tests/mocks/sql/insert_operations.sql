-- =============================================================================
-- Insert Mock Operations Function
-- =============================================================================
--
-- PURPOSE:
--   Inserts mock blockchain operations into the HAF operations table from JSON.
--
-- PREREQUISITES:
--   - types.sql must be loaded first (defines btracker_backend.operation_type)
--   - HAF database with hafd schema
-- =============================================================================

SET ROLE btracker_owner;

-- -----------------------------------------------------------------------------
-- Function: insert_mock_operations
-- -----------------------------------------------------------------------------
-- Inserts mock operations into the HAF operations table.
--
-- Parameters:
--   _block_json - JSON object with "operations" array containing op data
--
-- JSON Format:
--   {
--     "operations": [
--       {
--         "block_num": 90000001,
--         "op_type_id": 32,
--         "op_pos": 0,
--         "trx_in_block": 0,
--         "body": {"type": "transfer_to_savings_operation", ...}
--       }
--     ]
--   }
--
-- Notes:
--   - op_type_id must match hive.operation_types
--   - Operation body value (inner JSON) is extracted and stored as JSONB
--   - Operation ID is generated from (block_num, op_pos)
--   - custom_json operations get custom_json_type_id as HAF ingest sets it: the
--     hafd.custom_json_types id of the body's "id", registering an id HAF has
--     not seen yet (with an explicit id, as hived does, so the identity
--     sequence hived never advances is not used)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION btracker_backend.insert_mock_operations(IN _block_json JSON)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
AS
$BODY$
DECLARE
  __custom_json CONSTANT INT := btracker_backend.op_custom_json();
BEGIN
  INSERT INTO hafd.custom_json_types(id, custom_json_id) OVERRIDING SYSTEM VALUE
  SELECT (SELECT COALESCE(max(id), 0) FROM hafd.custom_json_types) + row_number() OVER (ORDER BY n.custom_json_id),
         n.custom_json_id
  FROM (
    SELECT DISTINCT o.body->'value'->>'id' AS custom_json_id
    FROM json_populate_recordset(NULL::btracker_backend.operation_type, _block_json->'operations') o
    WHERE o.op_type_id = __custom_json
      AND NOT EXISTS (SELECT 1 FROM hafd.custom_json_types cjt WHERE cjt.custom_json_id = o.body->'value'->>'id')
  ) n;

  INSERT INTO hafd.operations(
    id, trx_in_block, op_pos, op_type_id, body_value, custom_json_type_id)
  SELECT
    -- Generate operation ID from block num and operation position
    hafd.operation_id(o.block_num, o.op_pos),
    o.trx_in_block,
    o.op_pos,
    o.op_type_id,
    -- Extract inner value object from operation body JSON
    (o.body::JSONB)->'value',
    cjt.id
  FROM json_populate_recordset(
    NULL::btracker_backend.operation_type,
    _block_json->'operations'
  ) o
  LEFT JOIN hafd.custom_json_types cjt
    ON o.op_type_id = __custom_json AND cjt.custom_json_id = o.body->'value'->>'id';

END;
$BODY$;

RESET ROLE;
