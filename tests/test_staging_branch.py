"""TOOL-STAGING-BRANCH：dev/stg/* 合進 staging（只在 STABILIZE）、一般卡照舊進 main、自測以目標頭為底、
遠端沒有 staging 分支不出錯。每個案例印一行 STG_TEST 給驗收表讀（規格門檻現在定）。"""
from jet import config, staging, store
from tests.test_cardflow import CF

GIT_STG = {"staging": "staging", "staging_patterns": ["dev/stg/*"]}


class StagingBranch(CF):
    def mk_stg(self, cycle="STABILIZE", staging_head="s0", **kw):
        over = {"git": dict(GIT_STG), "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}}
        over.update(kw)
        s = self.mk(**over)
        self.repo.staging = staging_head
        if cycle is not None:
            store.set_meta(self.con, "cycle_state", cycle)
        return s

    def test_route(self):
        """目的：dev/stg/* 合進 staging、一般 dev/* 照舊合進 main；沒設 staging 時全部走主線。"""
        self.assertEqual(staging.route_branch("dev/stg/x", "main", "staging", ["dev/stg/*"]), "staging")
        self.assertEqual(staging.route_branch("dev/normal", "main", "staging", ["dev/stg/*"]), "main")
        self.assertEqual(staging.route_branch("dev/stg/x", "main", "", []), "main")   # 預設關
        with self.assertRaises(config.ConfigError):      # staging 不能指到主線
            config.parse({"git": {"remote": "x", "staging": "main"}, "cores": {"pool": "0-3"},
                          "commands": {"test": ["t"]}})
        s = self.mk_stg()
        self.repo.add("dev/stg/fix1"); self.appr("dev/stg/fix1")
        self.repo.add("dev/normal1"); self.appr("dev/normal1")
        self.go(until=lambda: self.merged() == {"dev/stg/fix1", "dev/normal1"})
        ok = (self.repo.staging == "s0>dev/stg/fix1"
              and self.repo.push_log_staging == [("s0>dev/stg/fix1", "staging", "s0")]
              and self.repo.main == "m0>dev/normal1" and self.s.main == "m0>dev/normal1")
        print(f"\nSTG_TEST case=route ok={1 if ok else 0}")
        self.assertTrue(ok, f"staging={self.repo.staging} main={self.repo.main} push={self.repo.push_log_staging}")

    def test_refuse_not_stabilizing(self):
        """不在 STABILIZE（或還沒有 cycle_state meta）：放行了也不合，印拒收行，卡留 queued。"""
        for cycle in (None, "BUILD"):
            s = self.mk_stg(cycle=cycle)
            self.repo.add("dev/stg/fix1"); self.appr("dev/stg/fix1")
            with self.assertLogs("jet", level="INFO") as cm:
                self.go(until=lambda: self.state("dev/stg/fix1") == "queued")
                self.tick(3)
            line = "STAGING_MERGE refused=not_stabilizing card=dev/stg/fix1"
            ok = (any(line in ln for ln in cm.output)
                  and self.state("dev/stg/fix1") == "queued"
                  and self.repo.staging == "s0" and self.repo.main == "m0"
                  and self.repo.push_log_staging == [] and self.repo.ff_log == [])
            print(f"\nSTG_TEST case=refuse_not_stabilizing ok={1 if ok else 0}")
            self.assertTrue(ok, f"cycle={cycle} state={self.state('dev/stg/fix1')} logs={[ln for ln in cm.output if 'STAGING' in ln]}")

    def test_selftest_base(self):
        """staging 卡的自測以 staging 頭為底（工作副本與 runs.base_sha 都是 staging 頭），一般卡以 main 為底。"""
        s = self.mk_stg()
        self.repo.add("dev/stg/fix1"); self.appr("dev/stg/fix1")
        self.repo.add("dev/normal1"); self.appr("dev/normal1")
        self.go(until=lambda: bool(self.ex.started))
        self.tick(2)
        rows = self.con.execute("SELECT branch, workdir, base_sha FROM runs WHERE kind='selftest'").fetchall()
        stg = [r for r in rows if r["branch"] == "dev/stg/fix1"]   # 執行器的 Job 沒有分支名：從 runs 表對（修測試：原本讀 Job.branch 會丟 AttributeError）
        norm = [r for r in rows if r["branch"] == "dev/normal1"]
        ok = (bool(stg) and stg[0]["workdir"].startswith("s0>") and stg[0]["base_sha"] == "s0"
              and (not norm or norm[0]["base_sha"] == "m0"))
        stg_jobs, run_bases = stg, {r["branch"]: r["base_sha"] for r in rows}
        print(f"\nSTG_TEST case=selftest_base ok={1 if ok else 0}")
        self.assertTrue(ok, f"stg_wd={[r['workdir'] for r in stg_jobs]} bases={run_bases}")

    def test_no_remote_staging(self):
        """遠端還沒有 staging 分支（下一張卡切版時才建）：不抛錯、不誤合進 main、不快轉。"""
        s = self.mk_stg(staging_head=None)
        self.assertIsNone(s._target_head_sha("dev/stg/fix1"))
        self.repo.add("dev/stg/fix1"); self.appr("dev/stg/fix1")
        with self.assertLogs("jet", level="INFO") as cm:
            self.go(until=lambda: self.state("dev/stg/fix1") == "queued")
            self.tick(3)
        ok = (self.state("dev/stg/fix1") == "queued"
              and self.repo.main == "m0" and self.repo.ff_log == []
              and self.repo.push_log_staging == []
              and any("STAGING_MERGE refused=no_remote_staging card=dev/stg/fix1" in ln for ln in cm.output))
        print(f"\nSTG_TEST case=no_remote_staging ok={1 if ok else 0}")
        self.assertTrue(ok, f"state={self.state('dev/stg/fix1')} main={self.repo.main}")
