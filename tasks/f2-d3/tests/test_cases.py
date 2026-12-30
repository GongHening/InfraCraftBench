"""The requests of cases.py."""
import os
import random
import unittest
from unittest import mock

from staging import MODEL, fake

import cases


class Requests(unittest.TestCase):
    def test_validation_order_and_defaults(self):
        calls = []

        def answer(ctx, body, code=400, error="", detail=None, *, raw=None, headers=()):
            calls.append((code, detail, bool(headers), raw is not None, body))
        ctx = fake(body=lambda **members: {"model": MODEL, "messages": "short", "max_tokens": 32, **members},
                   prompt=lambda tokens: [tokens])
        with mock.patch.object(cases.api, "rejected", side_effect=answer):
            cases.validation_order(ctx)
            cases.dependent_members(ctx)
        self.assertEqual(len(calls), 16)
        for code, detail, bad_tag, oversized, body in calls:
            unknown = body["model"] != MODEL
            invalid = {"n", "temperature", "stop", "response_format", "stream_options"} & set(body) \
                or body["max_tokens"] == 0 or isinstance(body["messages"], list) and isinstance(body["messages"][0], dict)
            self.assertEqual((code, detail), (413, None) if oversized else (400, None) if bad_tag or invalid
                             else (404, "model_not_found") if unknown else ("two rules expected", body))

    def test_the_default_of_max_tokens_counts_for_the_context_limit(self):
        served, refused = [], []
        ctx = fake(body=lambda **members: {"max_tokens": 32, **members}, prompt=lambda tokens: tokens, chat=served.append)
        with mock.patch.multiple(cases.api, context_limit=mock.DEFAULT,
                                 rejected=lambda ctx, body, detail: refused.append((body, detail))):
            cases.context_limit(ctx)
        self.assertEqual((served, refused), ([{"messages": 4864}], [({"messages": 4865}, "context_length_exceeded")]))

    @unittest.skipUnless(os.environ.get("SIMACCEL_LIB"), "needs the oracle's library (SIMACCEL_LIB, SIMTOK_LIB)")
    def test_oracle_searches(self):
        from native_grader.f2.context import InferenceContext
        from native_grader.simaccel import OraclePool

        for salt in (b"a" * 16, b"b" * 16, b"c" * 16):
            ctx = fake(oracle=OraclePool(salt), rng=random.Random(1),
                       body=lambda **members: {"model": MODEL, "messages": [{"role": "user", "content": "Hi"}], **members},
                       prompt=lambda tokens, **options: InferenceContext.prompt(ctx, tokens, **options))
            texts = lambda body, **changes: ctx.oracle.expected({**body, **changes})  # noqa: E731
            case = cases.overlapping_stops(ctx, ctx.body(stream=True, max_tokens=48, temperature=1.5, seed=1))
            shorter, longer = case["stop"]
            text, stopped = texts(case, stop=None)[0]["text"], texts(case)[0]["text"]
            self.assertTrue(longer.endswith(shorter) and stopped + longer == text[:len(stopped) + len(longer)])
            crossing = cases.crossing_stop(ctx, ctx.body(stream=True, max_tokens=48, temperature=1.5, seed=1))
            self.assertEqual(texts(crossing)[0]["finish_reason"], "stop")
            body, index = cases.partial_character(ctx)
            self.assertTrue(texts(body, max_tokens=index + 1)[1][-1].endswith("\ufffd"))
            ended = cases.ending_with_eos(ctx, ctx.body(stream=True, max_tokens=512, temperature=1.0))
            self.assertEqual(texts(ended, max_tokens=texts(ended)[0]["completion_tokens"])[0]["finish_reason"], "stop")
            body = cases.lasting(ctx, 224, stream=True, max_tokens=256)
            self.assertEqual([texts(body)[0][key] for key in ("prompt_tokens", "completion_tokens")], [224, 256])
            body = cases.holding(ctx, 40, 64, stream=True, max_tokens=96)
            held, plain = texts(body)[1], texts(body, stop=None)[1]
            self.assertEqual("".join(held), "".join(plain))     # no text is lost
            for count in range(41, 97):
                if 0 < len("".join(plain[40:count]).encode()) <= 112:     # the four stop strings begin with 112 bytes or more
                    self.assertLess(len("".join(held[:count])), len("".join(plain[:count])))
            body = cases.often_holding(ctx)
            held, plain = texts(body)[1], texts(body, stop=None)[1]
            waiting = sum(len("".join(held[:count])) < len("".join(plain[:count])) for count in range(1, len(plain)))
            self.assertGreater(waiting, len(plain) / 5)
            ctx.oracle.close()


if __name__ == "__main__":
    unittest.main()
