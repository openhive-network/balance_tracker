SET ROLE btracker_owner;

-- Convenience functions for commonly used operation types
-- These provide semantic names and avoid string literals scattered throughout the code
-- Each function returns the operation type ID by looking up the name in hafd.operation_types

-- Transfer operations
CREATE OR REPLACE FUNCTION btracker_backend.op_transfer()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::transfer_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_transfer_to_vesting()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::transfer_to_vesting_operation');
END;
$$;

-- Withdrawal operations
CREATE OR REPLACE FUNCTION btracker_backend.op_withdraw_vesting()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::withdraw_vesting_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_set_withdraw_vesting_route()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::set_withdraw_vesting_route_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_fill_vesting_withdraw()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::fill_vesting_withdraw_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_transfer_to_vesting_completed()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::transfer_to_vesting_completed_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_delayed_voting()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::delayed_voting_operation');
END;
$$;

-- Delegation operations
CREATE OR REPLACE FUNCTION btracker_backend.op_delegate_vesting_shares()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::delegate_vesting_shares_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_account_create_with_delegation()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::account_create_with_delegation_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_return_vesting_delegation()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::return_vesting_delegation_operation');
END;
$$;

-- Savings operations
CREATE OR REPLACE FUNCTION btracker_backend.op_transfer_to_savings()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::transfer_to_savings_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_transfer_from_savings()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::transfer_from_savings_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_cancel_transfer_from_savings()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::cancel_transfer_from_savings_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_fill_transfer_from_savings()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::fill_transfer_from_savings_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_interest()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::interest_operation');
END;
$$;

-- Reward operations
CREATE OR REPLACE FUNCTION btracker_backend.op_claim_reward_balance()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::claim_reward_balance_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_author_reward()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::author_reward_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_curation_reward()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::curation_reward_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_comment_reward()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::comment_reward_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_comment_benefactor_reward()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::comment_benefactor_reward_operation');
END;
$$;

-- Recurrent transfer operations
CREATE OR REPLACE FUNCTION btracker_backend.op_recurrent_transfer()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::recurrent_transfer_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_fill_recurrent_transfer()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::fill_recurrent_transfer_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_failed_recurrent_transfer()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::failed_recurrent_transfer_operation');
END;
$$;

-- Escrow operations
CREATE OR REPLACE FUNCTION btracker_backend.op_escrow_transfer()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::escrow_transfer_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_escrow_dispute()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::escrow_dispute_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_escrow_release()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::escrow_release_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_escrow_approved()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::escrow_approved_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_escrow_rejected()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::escrow_rejected_operation');
END;
$$;

-- Hardfork operations
CREATE OR REPLACE FUNCTION btracker_backend.op_hardfork_hive()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::hardfork_hive_operation');
END;
$$;

-- Balance-clearing virtual operations (#61): hived zeroes every balance of the account
CREATE OR REPLACE FUNCTION btracker_backend.op_clear_null_account_balance()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::clear_null_account_balance_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_consolidate_treasury_balance()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::consolidate_treasury_balance_operation');
END;
$$;

-- Limit order operations
CREATE OR REPLACE FUNCTION btracker_backend.op_limit_order_create()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::limit_order_create_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_limit_order_create2()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::limit_order_create2_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_limit_order_cancel()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::limit_order_cancel_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_limit_order_cancelled()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::limit_order_cancelled_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_fill_order()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::fill_order_operation');
END;
$$;

-- Convert operations
CREATE OR REPLACE FUNCTION btracker_backend.op_convert()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::convert_operation');
END;
$$;

CREATE OR REPLACE FUNCTION btracker_backend.op_fill_convert_request()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::fill_convert_request_operation');
END;
$$;

-- DHF (proposal) operations
CREATE OR REPLACE FUNCTION btracker_backend.op_proposal_pay()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::proposal_pay_operation');
END;
$$;

-- Custom JSON operations (used for RC delegations)
CREATE OR REPLACE FUNCTION btracker_backend.op_custom_json()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.operation_types WHERE name = 'hive::protocol::custom_json_operation');
END;
$$;

-- The custom_json_type_id of id='rc' custom_json operations (RC delegations); NULL
-- while HAF has seen none.
CREATE OR REPLACE FUNCTION btracker_backend.custom_json_rc()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT id FROM hafd.custom_json_types WHERE custom_json_id = 'rc');
END;
$$;

-- ----------------------------------------------------------------------------
-- Staged operation types
-- The op_type_ids the stagers of _btracker_ops_batch (btracker_prefetch_operations,
-- stage_shared_batch) copy: the types HAF's balance collector handles, which
-- get_impacted_balances_batch selects, and every op_*() above, the types the
-- process_* readers select. Of custom_json only id='rc' operations are staged
-- (btracker_backend.custom_json_rc). A reader of a type outside this set reads
-- nothing of it: add its op_*() function to the list below.
-- tests/maintenance/staged_op_types.sql fails while an op_*() is missing from it.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION btracker_backend.staged_op_types()
RETURNS SMALLINT[] LANGUAGE sql STABLE AS $$
  SELECT array_agg(t.id ORDER BY t.id)::SMALLINT[]
  FROM (
    SELECT ot.id
    FROM hafd.operation_types ot
    WHERE ot.name IN (SELECT * FROM hive.get_balance_impacting_operations())

    UNION

    -- An array, not an IN list: each function is then called once, not per row.
    SELECT unnest(ARRAY[
      btracker_backend.op_transfer(),
      btracker_backend.op_transfer_to_vesting(),
      btracker_backend.op_withdraw_vesting(),
      btracker_backend.op_set_withdraw_vesting_route(),
      btracker_backend.op_fill_vesting_withdraw(),
      btracker_backend.op_transfer_to_vesting_completed(),
      btracker_backend.op_delayed_voting(),
      btracker_backend.op_delegate_vesting_shares(),
      btracker_backend.op_account_create_with_delegation(),
      btracker_backend.op_return_vesting_delegation(),
      btracker_backend.op_transfer_to_savings(),
      btracker_backend.op_transfer_from_savings(),
      btracker_backend.op_cancel_transfer_from_savings(),
      btracker_backend.op_fill_transfer_from_savings(),
      btracker_backend.op_interest(),
      btracker_backend.op_claim_reward_balance(),
      btracker_backend.op_author_reward(),
      btracker_backend.op_curation_reward(),
      btracker_backend.op_comment_reward(),
      btracker_backend.op_comment_benefactor_reward(),
      btracker_backend.op_recurrent_transfer(),
      btracker_backend.op_fill_recurrent_transfer(),
      btracker_backend.op_failed_recurrent_transfer(),
      btracker_backend.op_escrow_transfer(),
      btracker_backend.op_escrow_dispute(),
      btracker_backend.op_escrow_release(),
      btracker_backend.op_escrow_approved(),
      btracker_backend.op_escrow_rejected(),
      btracker_backend.op_hardfork_hive(),
      btracker_backend.op_clear_null_account_balance(),
      btracker_backend.op_consolidate_treasury_balance(),
      btracker_backend.op_limit_order_create(),
      btracker_backend.op_limit_order_create2(),
      btracker_backend.op_limit_order_cancel(),
      btracker_backend.op_limit_order_cancelled(),
      btracker_backend.op_fill_order(),
      btracker_backend.op_convert(),
      btracker_backend.op_fill_convert_request(),
      btracker_backend.op_proposal_pay(),
      btracker_backend.op_custom_json()
    ])
  ) AS t(id)
  WHERE t.id IS NOT NULL;
$$;

-- ----------------------------------------------------------------------------
-- Vesting event kinds
-- Semantic names for the `kind` discriminator stored in the vesting history /
-- stats tables, so the bare 1/2/3/4 literals never appear in processing,
-- aggregation or endpoint code. Used by process_vesting_stats,
-- process_account_vesting_stats, get_impacted_vesting and the vesting endpoints.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION btracker_backend.vesting_kind_power_up()
RETURNS SMALLINT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN 1::SMALLINT; END; $$;

CREATE OR REPLACE FUNCTION btracker_backend.vesting_kind_power_down_init()
RETURNS SMALLINT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN 2::SMALLINT; END; $$;

CREATE OR REPLACE FUNCTION btracker_backend.vesting_kind_power_down_fill()
RETURNS SMALLINT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN 3::SMALLINT; END; $$;

CREATE OR REPLACE FUNCTION btracker_backend.vesting_kind_power_down_route_received()
RETURNS SMALLINT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN 4::SMALLINT; END; $$;

RESET ROLE;
