from obi.collector.sequence import DepthSequence, Status, TradeSequence


def test_depth_chain_ok_then_gap_then_recovers():
    seq = DepthSequence()
    assert seq.check(U=157, u=160, pu=149).status is Status.FIRST
    assert seq.check(U=161, u=170, pu=160).status is Status.OK
    gap = seq.check(U=181, u=190, pu=175)          # 171-175 lost
    assert gap.status is Status.GAP and (gap.expected, gap.got) == (170, 175)
    assert seq.check(U=191, u=200, pu=190).status is Status.OK   # chain continues from the new message


def test_depth_stale_duplicate_does_not_move_the_chain():
    seq = DepthSequence()
    seq.check(157, 160, 149)
    seq.check(161, 170, 160)
    assert seq.check(161, 170, 160).status is Status.STALE      # same message again
    assert seq.check(171, 180, 170).status is Status.OK


def test_depth_reset_on_reconnect():
    seq = DepthSequence()
    seq.check(157, 160, 149)
    seq.reset()
    assert seq.check(500, 510, 490).status is Status.FIRST     # no false gap across connections


def test_trade_ids():
    seq = TradeSequence()
    assert seq.check(100, 105).status is Status.FIRST
    assert seq.check(106, 106).status is Status.OK
    jump = seq.check(110, 112)
    assert jump.status is Status.GAP and (jump.expected, jump.got) == (107, 110)
    assert seq.check(100, 101).status is Status.STALE
