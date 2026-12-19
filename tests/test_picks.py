import json, os, sys, tempfile, time, unittest
from pathlib import Path
sys.path.insert(0, r'C:/code/yacaoCOde/gex-chart-terminal')
import app.core.config as C
import app.services.picks as P


def mk_daily_series(trend=1, n=120, base=1000.0):
    """合成 1d 日线：先横盘形成密集带，再按趋势持续增仓/减仓。

    返回 (series, spot)：spot 取后段价格中枢，与日线价量匹配，便于结构分析命中预期形态。
    """
    t = []; o = []; h = []; l = []; c = []; v = []; oi = []
    px = base; oiv = 100000.0
    for i in range(n):
        if i < 80:
            px += 5 if (i % 2 == 0) else -5
            o_ = px - 2; c_ = px + 2
        else:
            px += 6 * trend
            o_ = px - 1; c_ = px + 3
        hi = max(o_, c_) + 1; lo = min(o_, c_) - 1
        oi.append(oiv + (i * 300 * trend))
        o.append(o_); h.append(hi); l.append(lo); c.append(c_); v.append(5000)
        t.append(1700000000000 + i * 86400000)
    series = {"t_ms": t, "open": o, "high": h, "low": l, "close": c, "volume": v, "open_interest": oi}
    return series, float(c[-1])


class PicksTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._old = P.DAILY_PICKS_CACHE_PATH
        P.DAILY_PICKS_CACHE_PATH = Path(self._tmp.name) / 'daily_picks_cache.json'
        P._DAILY_PICKS_SCAN_STATE.update({'day': '', 'pool_sig': ''})
        try:
            import app.services.sixdim as S
            self._S = S
            self._saved_daily = dict(S._SIXDIM_DAILY_SERIES)
            with S._SIXDIM_DAILY_LOCK:
                S._SIXDIM_DAILY_SERIES.clear()
        except Exception:
            self._S = None
            self._saved_daily = None

    def tearDown(self):
        P.DAILY_PICKS_CACHE_PATH = self._old
        self._tmp.cleanup()
        if self._S is not None:
            with self._S._SIXDIM_DAILY_LOCK:
                self._S._SIXDIM_DAILY_SERIES.clear()
                self._S._SIXDIM_DAILY_SERIES.update(self._saved_daily or {})

    def _res(self, sym='l', score=72, bias='多', resolved='DCE.test999', engine='rule', spot=123.4, last_close=1240.0):
        return {'ok': True, 'symbol': sym, 'resolved_symbol': resolved, 'score': score, 'bias': bias,
                'dims': {'fundamental': {'available': True, 'signal': 1 if score > 0 else -1, 'score': abs(score), 'desc': 'test'}},
                'vol_metrics': {'atmv_percentile': 55.0}, 'updated_at': time.strftime('%Y-%m-%d %H:%M'), 'engine': engine,
                'spot': spot, 'lastClose': last_close}

    def _remember(self, resolved, trend=1, spot=1240.0):
        """记住某合约日线；spot 为结构分析用的现价（应接近日线最新收盘）。"""
        series, close = mk_daily_series(trend=trend)
        self._S._sixdim_daily_remember(resolved, series, int(series['t_ms'][-1]))
        return series, close, spot

    def test_build_pick_row_with_structure_long(self):
        series, close, spot = self._remember('DCE.test999', trend=1, spot=1240.0)
        row = P.build_pick_row(self._res(spot=spot, last_close=close), 'l')
        self.assertEqual(row['resolved_symbol'], 'DCE.test999')
        self.assertEqual(row['score'], 72)
        # 结构分析（日线）：强多头 → 方向多、确定性/等级齐全、带关键位
        st = row['structure']
        self.assertTrue(st['available'])
        self.assertEqual(st['interval'], '1d')
        self.assertEqual(st['dir_value'], 1)
        self.assertGreaterEqual(int(st['certainty']), 60)
        self.assertIn(st['grade'], ('A', 'B'))
        self.assertEqual(row['direction'], '多')
        self.assertEqual(row['dir_value'], 1)
        self.assertEqual(row['resonance'], 'aligned')
        self.assertTrue(row['certified'])
        self.assertGreaterEqual(len(row['supports']) + len(row['resistances']), 1)
        self.assertGreaterEqual(row['pick_score'], 0)
        self.assertEqual(row['reasons'][0]['key'], 'fundamental')

    def test_structure_short_conflict_downgraded(self):
        # 六维偏多，但日线结构显示价格在密集带下方 → 冲突降权
        series, close, spot = self._remember('DCE.beaR', trend=-1, spot=1240.0)
        row = P.build_pick_row(self._res(score=70, bias='多', resolved='DCE.beaR', spot=spot, last_close=close), 'l')
        st = row['structure']
        self.assertTrue(st['available'])
        self.assertNotEqual(st['dir_value'], 0)
        # 结构方向与六维多相反 → 冲突并降权
        if st['dir_value'] < 0:
            self.assertEqual(row['resonance'], 'conflict')
            self.assertEqual(row['direction'], '空')
            self.assertFalse(row['eligible'])
            self.assertLess(row['pick_score'], 67 + 35 + 8)

    def test_resonance_ranks_above_missing_structure(self):
        # 两个品种同为新多：带结构(AAA)应排在无结构(DDD)前
        series, close, spot = self._remember('DCE.AAA', trend=1, spot=1240.0)
        P.on_sixdim_scored(self._res(score=80, bias='多', resolved='DCE.AAA', spot=spot, last_close=close), 'l')
        P.on_sixdim_scored(self._res(score=85, bias='多', resolved='DCE.DDD', spot=spot, last_close=1240.0), 'd')
        body = P.build_picks_response('all', top=10, min_score=50)
        self.assertEqual(body['picks'][0]['resolved_symbol'], 'DCE.AAA')
        self.assertEqual(body['picks'][0]['resonance'], 'aligned')

    def test_structure_missing_falls_back_to_sixdim(self):
        # 没有日线 → 结构缺失，退回六维方向且不认证
        row = P.build_pick_row(self._res(score=80, bias='多', resolved='DCE.noDaily'), 'l')
        st = row['structure']
        self.assertFalse(st['available'])
        self.assertEqual(row['direction'], '多')
        self.assertEqual(row['dir_value'], 1)
        self.assertEqual(row['resonance'], 'single')
        self.assertEqual(row['resonance_label'], '单一信号')
        self.assertFalse(row['certified'])
        self.assertEqual(row['supports'], [])
        self.assertEqual(row['resistances'], [])

    def test_score_below_min_excluded(self):
        self._remember('DCE.test999', trend=1)
        P.on_sixdim_scored(self._res(score=-30, bias='空', resolved='DCE.test999'), 'l')
        body = P.build_picks_response('all', top=5, min_score=120)
        self.assertTrue(body['rows_ready'])
        self.assertEqual(body['picks'], [])
        self.assertEqual(body['shorts'], [])

    def test_hook_merges_and_api_reads_cache(self):
        sa, ca, sp = self._remember('DCE.AAA', trend=1, spot=1240.0)
        sb, cb, _ = self._remember('SHFE.BBB', trend=-1, spot=1240.0)
        sc, cc, _ = self._remember('CZCE.CCC', trend=1, spot=1240.0)
        P.on_sixdim_scored(self._res(score=80, bias='多', resolved='DCE.AAA', spot=sp, last_close=ca), 'l')
        P.on_sixdim_scored(self._res(score=-70, bias='空', resolved='SHFE.BBB', spot=1240.0, last_close=cb), 'rb')
        P.on_sixdim_scored(self._res(score=62, bias='多', resolved='CZCE.CCC', spot=1240.0, last_close=cc), 'SR')
        body = P.build_picks_response('all', top=10, min_score=50)
        self.assertTrue(body['rows_ready'])
        syms = [p['resolved_symbol'] for p in body['picks']]
        self.assertIn('DCE.AAA', syms)
        self.assertEqual([p['resolved_symbol'] for p in body['shorts']], ['SHFE.BBB'])
        self.assertEqual(body['source'], 'sixdim_structure_seat')
        self.assertTrue(body['picks'][0]['structure']['available'])
        # 同合约再算一次 → 替换而非重复
        P.on_sixdim_scored(self._res(score=90, bias='多', resolved='DCE.AAA', spot=sp, last_close=ca), 'l')
        body2 = P.build_picks_response('all', top=10, min_score=50)
        self.assertEqual(sum(1 for p in body2['picks'] if p['resolved_symbol'] == 'DCE.AAA'), 1)
        aaa = [p for p in body2['picks'] if p['resolved_symbol'] == 'DCE.AAA'][0]
        self.assertEqual(aaa['score'], 90)

    def test_empty_cache_not_ready(self):
        body = P.build_picks_response('all')
        self.assertFalse(body['rows_ready'])
        self.assertEqual(body['picks'], [])

    def test_rebuild_from_sixdim_cache_zero_network(self):
        from app.core.state import _SIXDIM_CACHE, _SIXDIM_CACHE_LOCK
        sa, ca, sp = self._remember('DCE.AAA', trend=1, spot=1240.0)
        sb, cb, _ = self._remember('SHFE.BBB', trend=-1, spot=1240.0)
        with _SIXDIM_CACHE_LOCK:
            saved = dict(_SIXDIM_CACHE)
            _SIXDIM_CACHE.clear()
            _SIXDIM_CACHE['AUTO|main|rule|l'] = {'t': time.time(), 'payload': self._res(score=70, bias='多', resolved='DCE.AAA', spot=sp, last_close=ca)}
            _SIXDIM_CACHE['AUTO|main|rule|rb'] = {'t': time.time(), 'payload': self._res(score=-60, bias='空', resolved='SHFE.BBB', spot=1240.0, last_close=cb)}
            _SIXDIM_CACHE['AUTO|main|rule|bad'] = {'t': time.time(), 'payload': {'ok': False}}
        try:
            n = P.rebuild_from_sixdim_cache()
        finally:
            with _SIXDIM_CACHE_LOCK:
                _SIXDIM_CACHE.clear(); _SIXDIM_CACHE.update(saved)
        self.assertEqual(n, 2)
        body = P.build_picks_response('all', top=5, min_score=50)
        self.assertEqual(len(body['picks']), 2)
        self.assertTrue(all(p['structure']['available'] for p in body['picks']))

    def test_force_cache_write_is_under_path(self):
        series, close, spot = self._remember('DCE.test999', trend=1, spot=1240.0)
        P.on_sixdim_scored(self._res(spot=spot, last_close=close), 'l')
        data = json.loads(P.DAILY_PICKS_CACHE_PATH.read_text(encoding='utf-8'))
        self.assertEqual(data['date'], time.strftime('%Y-%m-%d'))
        self.assertEqual(data['v'], P._DAILY_PICKS_VERSION)
        self.assertIn('all', data['entries'])
        self.assertEqual(len(data['entries']['all']['rows']), 1)

    def test_missing_sixdim_fields(self):
        # 缺 score / 满字段的 res 不能抛异常
        for bad in ({}, {'ok': True}, {'ok': True, 'resolved_symbol': 'X.AAA'}):
            self.assertIsNone(P.build_pick_row(bad, 'x'))
        row = P.build_pick_row({'ok': True, 'resolved_symbol': 'X.AAA', 'score': 0, 'bias': '中性', 'dims': {}}, 'x')
        self.assertIsNotNone(row)
        self.assertEqual(row['direction'], '')

    def test_universe_filter_pool_and_fav(self):
        sa, ca, sp = self._remember('DCE.AAA', trend=1, spot=1240.0)
        sb, cb, _ = self._remember('SHFE.BBB', trend=-1, spot=1240.0)
        P.on_sixdim_scored(self._res(score=80, bias='多', resolved='DCE.AAA', spot=sp, last_close=ca), 'l')
        P.on_sixdim_scored(self._res(score=-70, bias='空', resolved='SHFE.BBB', spot=1240.0, last_close=cb), 'rb')
        import app.services.favorites as F
        orig_pool, orig_fav = F._load_main_pool, F._load_favorites
        try:
            F._load_main_pool = lambda: ['DCE.AAA']
            F._load_favorites = lambda: ['SHFE.BBB']
            body = P.build_picks_response('pool', top=10, min_score=50)
            self.assertEqual([p['resolved_symbol'] for p in body['picks']], ['DCE.AAA'])
            body2 = P.build_picks_response('fav', top=10, min_score=50)
            self.assertEqual([p['resolved_symbol'] for p in body2['picks']], ['SHFE.BBB'])
        finally:
            F._load_main_pool, F._load_favorites = orig_pool, orig_fav


class ThreeDimGradingTests(unittest.TestCase):
    def test_resonance_and_grade(self):
        self.assertEqual(P._resonance_of(1, 1, 1), 'triple_aligned')
        self.assertEqual(P._resonance_of(1, 1, 0), 'aligned')
        self.assertEqual(P._resonance_of(1, -1, 1), 'conflict')
        self.assertEqual(P._resonance_of(1, 0, 0), 'single')
        self.assertEqual(P._grade_of(1, 80, 1, 70, 1, 80, 'triple_aligned'), 'S')
        self.assertEqual(P._grade_of(1, 80, 1, 70, 0, 0, 'aligned'), 'A')
        self.assertEqual(P._grade_of(1, 80, 0, 0, 0, 0, 'single'), 'B')
        self.assertEqual(P._grade_of(1, 80, -1, 70, 1, 80, 'conflict'), 'C')

    def test_seat_signal_opposing_and_strength(self):
        from app.services.picks_seat import _derive_base, _strength

        data = {
            'date': '2026-12-19',
            'main_contract': 'AAA2701',
            'net5_dates': ['2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18', '2026-12-19'],
            'members': [
                {'member': '中信期货', 'group': 'institution', 'net': 1000, 'net_chg': 200,
                 'net5_chg': [50, 60, 70, 80, 90]},
                {'member': '东财期货', 'group': 'family', 'net': -600, 'net_chg': -100,
                 'net5_chg': [-20, -30, -10, -40, -50]},
            ],
        }
        sig = _derive_base(data)
        self.assertEqual(sig['dir_value'], 1)
        self.assertTrue(sig['opposed'])
        self.assertEqual(sig['counter_net'], -600)
        self.assertEqual(sig['streak'], 5)
        sig['cost_favor'] = False
        sig['near_cost'] = False
        self.assertGreater(_strength(sig), 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
