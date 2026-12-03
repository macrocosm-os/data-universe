"""default_blacklist must not count a request against a validator's allowance before its signature is verified.

The axon runs the blacklist before default_verify, so an unsigned or forged request that only claims a
validator hotkey used to consume that validator's per-period allowance.
"""
import datetime as dt
import threading
import unittest
from collections import defaultdict
from types import SimpleNamespace

import bittensor as bt
from bittensor_wallet import Keypair

from common.protocol import GetDataEntityBucket
from neurons.miner import Miner


class _Meta:
    def __init__(self, hotkeys):
        self.hotkeys = hotkeys
        self.validator_permit = [True] * len(hotkeys)
        self.S = [1_000_000.0] * len(hotkeys)


def _miner(own, validator_hotkey):
    m = SimpleNamespace()
    m.wallet = SimpleNamespace(hotkey=own)
    m.metagraph = _Meta([validator_hotkey])
    m.vpermit_rao_limit = 10_000
    m.request_lock = threading.RLock()
    m.last_cleared_request_limits = dt.datetime.now()
    m.requests_by_type_by_hotkey = {GetDataEntityBucket: defaultdict(lambda: 0)}
    m._dendrite_signature_ok = lambda syn, hk: Miner._dendrite_signature_ok(m, syn, hk)
    return m


def _synapse(validator, own_ss58, signer=None, signed=True):
    syn = GetDataEntityBucket()
    syn.dendrite = bt.TerminalInfo(hotkey=validator.ss58_address, ip="203.0.113.7", nonce=123456789, uuid="u-1")
    if signed:
        msg = f"{syn.dendrite.nonce}.{syn.dendrite.hotkey}.{own_ss58}.{syn.dendrite.uuid}.{syn.computed_body_hash}"
        syn.dendrite.signature = "0x" + (signer or validator).sign(msg).hex()
    return syn


class TestBlacklistVerifyBeforeCount(unittest.TestCase):
    def setUp(self):
        self.own = Keypair.create_from_uri("//MinerUnderTest")
        self.validator = Keypair.create_from_uri("//Validator")
        self.attacker = Keypair.create_from_uri("//Attacker")
        self.m = _miner(self.own, self.validator.ss58_address)

    def _count(self):
        return self.m.requests_by_type_by_hotkey[GetDataEntityBucket][self.validator.ss58_address]

    def test_unsigned_claim_is_refused_and_not_counted(self):
        blocked, _ = Miner.default_blacklist(self.m, _synapse(self.validator, self.own.ss58_address, signed=False))
        self.assertTrue(blocked)
        self.assertEqual(self._count(), 0)

    def test_forged_signature_is_refused_and_not_counted(self):
        syn = _synapse(self.validator, self.own.ss58_address, signer=self.attacker)
        blocked, _ = Miner.default_blacklist(self.m, syn)
        self.assertTrue(blocked)
        self.assertEqual(self._count(), 0)

    def test_genuine_request_is_allowed_after_forgeries(self):
        for _ in range(5):
            Miner.default_blacklist(self.m, _synapse(self.validator, self.own.ss58_address, signed=False))
        blocked, _ = Miner.default_blacklist(self.m, _synapse(self.validator, self.own.ss58_address))
        self.assertFalse(blocked)
        self.assertEqual(self._count(), 1)


if __name__ == "__main__":
    unittest.main()
