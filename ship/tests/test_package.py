import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "skills" / "ship" / "SKILL.md"


def frontmatter(text):
    match = re.match(r"---\n(.*?)\n---\n", text, re.S)
    assert match, "missing frontmatter"
    return match.group(1)


class ShipPackageTest(unittest.TestCase):
    def test_skill_has_required_frontmatter(self):
        text = SKILL.read_text()
        self.assertTrue(text.startswith("---\n"))
        self.assertRegex(text, r"(?m)^name: ship$")
        self.assertRegex(text, r"(?m)^description: .+")

    def test_referenced_files_ship(self):
        text = SKILL.read_text()
        refs = set(re.findall(r"(?<!https:)(?<!http:)(?:scripts|references|assets|agents)/[A-Za-z0-9_./-]+", text))
        for relative in refs:
            self.assertTrue((SKILL.parent / relative).exists(), relative)

    def test_no_duplicate_skill_payload(self):
        self.assertEqual(list(ROOT.glob("**/SKILL.md")), [SKILL])
        self.assertTrue((SKILL.parent / "agents" / "openai.yaml").exists())

    def test_readme_has_install_lines(self):
        readme = (ROOT / "README.md").read_text()
        self.assertIn("https://skills.sh/Parcha-ai/parcha-skills/ship", readme)
        self.assertIn("npx skills add Parcha-ai/parcha-skills --skill ship", readme)

    def test_description_makes_ship_the_continuation_after_a_pr_opens(self):
        description = frontmatter(SKILL.read_text())
        self.assertIn("default next step whenever this session opens a pull request", description)
        self.assertIn("without waiting for another prompt", description)
        self.assertIn("Defers to the repository's own ship or ship-pr skill", description)
        self.assertIn("Review-only, status, and planning requests stay read-only", description)

    def test_routes_to_the_repository_skill_before_the_generic_lifecycle(self):
        text = SKILL.read_text()
        route = text.index("## Route to the repository's lifecycle")
        generic = text.index("## Generic lifecycle")
        self.assertLess(route, generic)
        section = text[route:generic]
        # A repo's `ship` orchestrates its `ship-pr` gate where both exist, so `ship` is checked first.
        self.assertLess(section.index("skills/ship/SKILL.md"), section.index("skills/ship-pr/SKILL.md"))
        self.assertIn("Pass the user's arguments through unchanged", section)
        self.assertIn("Skip a path whose real path is this skill's own file", " ".join(section.split()))

    def test_stage_boundaries_are_not_stopping_points(self):
        text = SKILL.read_text()
        section = text[text.index("## Continue by default"):text.index("## Route to the repository's lifecycle")]
        self.assertIn("Opening a pull request does not end the task", section)
        self.assertIn("whether or not anyone typed `/ship`", section)
        for restriction in ("`--to review`", "`--prepare-only`", "\"don't merge\""):
            self.assertIn(restriction, section)

    def test_authorization_is_applied_never_granted(self):
        text = SKILL.read_text()
        section = text[text.index("## Standing authorization"):text.index("## Generic lifecycle")]
        self.assertIn("This skill grants no permission and records none", section)
        self.assertIn("take the stricter result", section)
        self.assertIn("stop at `merge-ready`", section)
        self.assertIn("Never retry a refused approval", section)
        self.assertIn("Never create, widen, or infer a standing authorization", text)

    def test_landing_is_head_pinned_and_never_admin(self):
        text = SKILL.read_text()
        self.assertIn("gh pr merge <n> --auto --match-head-commit <sha>", text)
        self.assertIn("Never use `--admin`", text)
        self.assertIn("never as a draft", text)

    def test_generic_lifecycle_calls_shared_skills_by_name(self):
        text = SKILL.read_text()
        section = text[text.index("## Generic lifecycle"):text.index("## Report")]
        for name in ("precap", "tdd", "blast-radius", "autoqa", "unslop", "review-loop", "verify-release"):
            self.assertIn(f"`{name}`", section)


    def test_missing_prerequisites_are_named_and_never_skip_a_stage(self):
        text = " ".join(SKILL.read_text().split())
        self.assertIn("check which of the shared skills named below are installed", text)
        self.assertIn("npx skills add Parcha-ai/parcha-skills --skill <name> --global", text)
        self.assertIn("Never skip a stage because its skill is missing", text)

    def test_readme_installs_every_prerequisite_of_the_generic_lifecycle(self):
        readme = (ROOT / "README.md").read_text()
        prerequisites = ("precap", "tdd", "blast-radius", "autoqa", "unslop", "review-loop", "verify-release")
        loop = f"for skill in ship {' '.join(prerequisites)}; do"
        self.assertEqual(readme.count(loop), 3)
        section = SKILL.read_text()
        section = section[section.index("## Generic lifecycle"):section.index("## Report")]
        for name in prerequisites:
            self.assertIn(f"`{name}`", section)

if __name__ == "__main__":
    unittest.main()
