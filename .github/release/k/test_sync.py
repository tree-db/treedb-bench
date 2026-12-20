from unittest.mock import patch
import unittest
import sync

A = "a" * 40
B = "b" * 40


class Reconcile(unittest.TestCase):
    def test_repair_after_main_moves(self):
        env = dict(GITHUB_REPOSITORY=sync.REPO, GITHUB_REF="refs/heads/main",
                   GITHUB_SHA=A, GITHUB_WORKFLOW_SHA=A, GITHUB_RUN_ATTEMPT="2")
        responses = {"commits/main": {"sha": B}, f"compare/{A}...{B}": {"merge_base_commit": {"sha": A}},
                     "actions/variables/TREEDB_RELEASE_ENABLED": {"value": "true"}}
        with patch.dict(sync.os.environ, env), patch.object(sync, "api", side_effect=lambda _, p: responses[p]), \
                patch.object(sync, "target", return_value=A) as tag:
            sync.guard("v0.1.0")
            with self.assertRaises(ValueError):
                sync.guard()
            for wrong in (None, B):
                tag.return_value = wrong
                with self.assertRaises(ValueError):
                    sync.guard("v0.1.0")
            tag.return_value = A
            sync.os.environ["GITHUB_RUN_ATTEMPT"] = "1"
            with self.assertRaises(ValueError):
                sync.guard("v0.1.0")

    def test_held_even_on_retry(self):
        for target in (None, A):
            with self.assertRaises(ValueError):
                sync.plan(False, A, target, {}, {"file": A})

    def test_duplicate_and_partial(self):
        assets = {"archive": A, "manifest": B}
        self.assertEqual(sync.plan(True, A, A, assets, assets), (False, []))
        self.assertEqual(sync.plan(True, A, A, {"archive": A}, assets), (False, ["manifest"]))
        self.assertEqual(sync.plan(True, A, None, {}, assets), (True, ["archive", "manifest"]))

    def test_conflicts(self):
        for target, actual in ((B, {}), (A, {"extra": A}), (A, {"asset": B}), (None, {"asset": A})):
            with self.assertRaises(ValueError):
                sync.plan(True, A, target, actual, {"asset": A})

    def test_matching_tag_only(self):
        self.assertEqual(sync.bench_tag("v0.1.2","v0.1.1",False),"v0.1.2")
        for tag in ("v0.1.2","v0.1.3"):
            with self.assertRaises(ValueError):
                sync.bench_tag("v0.1.2",tag,False)
        self.assertEqual(sync.bench_tag("v0.1.2","v0.1.2",True),"v0.1.2")

    def test_require_cluster(self):
        from unittest.mock import patch
        with patch.dict(sync.os.environ, GH_TOKEN="local", QUALIFICATION_READ_TOKEN="read"), patch("sync.releases",return_value=[]):
            with self.assertRaisesRegex(ValueError,"unique qualified cluster"):
                sync.cluster(None,{},{"module_versions":{"engine":"v0.1.0"}},{})

    def test_protection(self):
        def rule(types, actors):
            return {"target":"tag", "enforcement":"active", "bypass_actors":actors,
                    "conditions":{"ref_name":{"include":["refs/tags/v*"], "exclude":[]}},
                    "rules":[{"type": t} for t in types]}
        writer = [{"actor_type":"Integration", "actor_id":10, "bypass_mode":"always"}]
        create = rule(["creation"], writer)
        fixed = rule(["update","deletion"], [])
        sync.protected([create, fixed], 10)
        omitted_create = {k: v for k, v in create.items() if k != "bypass_actors"}
        omitted_fixed = {k: v for k, v in fixed.items() if k != "bypass_actors"}
        omitted_combined = {k: v for k, v in rule(["creation", "update", "deletion"], []).items() if k != "bypass_actors"}
        sync.protected([omitted_create, omitted_fixed], 10)
        wrong_actor = [{"actor_type":"Integration", "actor_id":99, "bypass_mode":"always"}]
        for bad in ([create], [fixed], [omitted_combined],
                    [create, rule(["update","deletion"],writer)],
                    [fixed,rule(["creation"], writer * 2)], [fixed,dict(create,enforcement="evaluate")],
                    [fixed, rule(["creation"], wrong_actor)],
                    [omitted_create, rule(["update","deletion"], wrong_actor)]):
            with self.assertRaises(ValueError):
                sync.protected(bad, 10)

    def test_unfinished_release_reserves_version(self):
        release = {"tag_name":"v0.1.0", "body":"Qualified against TreeDB v0.1.2.", "assets":[]}
        self.assertEqual(sync.interrupted(release), "v0.1.2")
        self.assertIsNone(sync.interrupted(dict(release, body="legacy release")))

    def test_proof_absence_blocks_explicit_version(self):
        from unittest.mock import patch
        release = {"tag_name":"v0.1.1","assets":[]}
        with patch("sync.reader", return_value=__import__("contextlib").nullcontext()), patch("sync.releases", side_effect=[[], [release]]):
            with self.assertRaisesRegex(ValueError, "qualification missing"):
                sync.outstanding("v0.1.1")

    def test_repaired_publication(self):
        from unittest.mock import patch
        release = {"tag_name":"v0.1.0", "assets":[{"name":"publication.json"},{"name":"publication-22-1.json"}]}
        def audit(_, name):
            return {"publisher":11 if name == "publication.json" else 22, "attempt":1}
        def run(_, path):
            return {"head_sha":A, "path":".github/workflows/sync-treedb.yml",
                    "conclusion":"success" if path.endswith("/22") else "failure", "run_attempt":1}
        with patch("sync.audit",side_effect=audit), patch("sync.api",side_effect=run), patch("sync.target",return_value=A):
            self.assertTrue(sync.successful(release))
            release["assets"].pop()
            self.assertFalse(sync.successful(release))

    def test_prerelease_order(self):
        self.assertLess(sync.version_order("v0.1.2-0.123-abc"),sync.version_order("v0.1.2"))
        self.assertGreater(sync.version_order("v0.1.3-0.123-abc"),sync.version_order("v0.1.2"))
