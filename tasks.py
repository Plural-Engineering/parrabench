"""Pallets Click merged PRs used by the four-worker workload."""
import ast
from pathlib import Path
import subprocess
import tarfile

BASE = "8dd4d60eb5ad4532abdd9b2809a7d9e2aa679b87"
SOURCE = "https://github.com/pallets/click"

# Each wave starts its four workers on the same integrated tree. The second
# wave's pager cleanup test depends on the text-mode pager fix in wave one.
WAVES = [
    {
        "3677": "Make style() and secho() preserve 256-color index zero and reject invalid foreground/background colors. Accept named colors, byte indices, and RGB lists or tuples of three integer bytes. Reject all other values, including booleans, with a ValueError containing 'Unknown color'. See src/click/termui.py.",
        "3678": "A command parameter named help must coexist with Click's automatic help option. Store the latter under _click_default_help and warn if a user parameter claims that name ('reserved for the automatic help option') or if a positional argument shares a storage name ('is used by an argument'). Preserve feature switches that intentionally share a name. Update existing info-dict expectations where needed.",
        "3728": "Make Command.get_help_option_names preserve declaration order across hash seeds while dropping duplicate names and names already used by a parameter. See src/click/core.py.",
        "3739": "Restore text-mode output for the temporary-file pager backend. It must accept str writes instead of raising TypeError, and honor ANSI color settings. See src/click/_termui_impl.py.",
    },
    {
        "3681": "Make unstyle and the ANSI handling behind help wrapping strip full CSI sequences, including non-SGR cursor/erase controls. Preserve printable and incomplete sequences. See src/click/_compat.py.",
        "3769": "Make the progress bar settle at the final position when update_min_steps does not divide its length, for iteration and explicit updates. See src/click/_termui_impl.py.",
        "3764": "When the temporary-file pager raises while writing, close its file before unlinking so Windows does not mask the original exception. Preserve existing pager behavior. See src/click/_termui_impl.py.",
        "3781": "Allow click.edit(filename=...) to accept an os.PathLike and an iterable of paths as well as strings. Preserve the distinction between a single filename and an iterable. See src/click/termui.py and src/click/_termui_impl.py.",
    },
]
# Existing public selectors at BASE. The evaluator also runs the held-out tests.
REPAIR_TESTS = {
    "3677": "tests/test_utils/test_style.py::test_styling",
    "3678": (
        "tests/test_commands.py::test_help_param_priority "
        "tests/test_info_dict.py::test_argument_to_info_dict_help "
        "tests/test_options.py::test_flag_duplicate_names"
    ),
    "3728": "tests/test_commands.py::test_help_param_priority",
    "3739": "tests/test_termui.py::test_echo_via_pager_real_pager_handles_ansi",
    "3681": "tests/test_compat.py::test_should_strip_ansi",
    "3769": "tests/test_termui.py::test_progress_bar_update_min_steps",
    "3764": "tests/test_termui.py::test_get_pager_file_flushes_stream_on_exception",
    "3781": "tests/test_termui.py::test_edit",
}

UPSTREAM_TESTS = {
    "3677": ("8a4ce84", {"tests/test_utils/test_style.py": ["test_styling", "test_styling_invalid_color"]}),
    "3678": ("b67832c", {
        "tests/test_basic.py": ["test_param_named_help", "test_param_squatting_help_option_name", "test_option_reusing_help_flag"],
        "tests/test_options.py": ["test_argument_sharing_param_name_warning", "test_options_sharing_name_no_warning"],
    }),
    "3728": ("9c4dfda", {"tests/test_commands.py": ["test_get_help_option_names"]}),
    "3739": ("8b44edf", {"tests/test_termui.py": [
        "_force_tempfile_pager", "_page_with_get_pager_file", "_page_with_echo_via_pager",
        "test_tempfile_pager_accepts_text", "test_tempfile_pager_handles_ansi",
    ]}),
    "3681": ("8c1a0a7", {"tests/test_compat.py": None}),
    "3769": ("150d107", {"tests/test_termui.py": ["FakeClock", "test_progressbar_lands_on_final_position"]}),
    "3764": ("fc5c7f4", {"tests/test_termui.py": ["_force_tempfile_pager", "test_tempfile_pager_closes_file_before_unlink"]}),
    "3781": ("e1fd594", {"tests/test_termui.py": ["test_edit_pathlib"]}),
}


def upstream(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def extract_tests(source, names):
    if names is None:
        return source
    lines = source.splitlines()
    selected = []
    found = set()
    for node in ast.parse(source).body:
        name = getattr(node, "name", None)
        if name in names:
            found.add(name)
        elif not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        first = min([node.lineno, *(item.lineno for item in getattr(node, "decorator_list", ()))])
        selected.append("\n".join(lines[first - 1:node.end_lineno]))
    if found != set(names):
        raise ValueError(f"Missing upstream tests: {set(names) - found}")
    return "\n\n".join(selected) + "\n"


def prepare(repo, output):
    output.mkdir(mode=0o700)
    (output / "base.tar").write_bytes(upstream(repo, "archive", BASE))
    test_root = output / "upstream-tests"
    test_root.mkdir()
    for task, (commit, files) in UPSTREAM_TESTS.items():
        for index, (path, names) in enumerate(files.items()):
            source = upstream(repo, "show", f"{commit}:{path}").decode()
            target = test_root / f"test_pr_{task}_{index}.py"
            target.write_text(extract_tests(source, names))


def checkout(archive, destination):
    with tarfile.open(archive) as source:
        source.extractall(destination, filter="data")
