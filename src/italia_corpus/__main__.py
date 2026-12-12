import argparse
import os
import sys
from pathlib import Path

github_client = None
verify_github_session = None
extract_and_push = None
upstream_collections_are_cached = None


def main(argv: list[str] | None = None) -> None:
    args_in = sys.argv[1:] if argv is None else list(argv)
    if args_in and args_in[0] == "normattiva":
        args_in = args_in[1:]
    elif args_in and args_in[0] in {
        "get", "search", "verify", "download", "prepare", "gazzetta", "gazzetta-sync",
        "gazzetta-act", "embed", "retrieve", "benchmark", "benchmark-sample", "compare",
        "eurlex", "publish-hf",
    }:
        from .cli import main as cli_main
        raise SystemExit(cli_main(args_in))
    parser = argparse.ArgumentParser(
        description="Scarica e converte le collezioni Normattiva in uno snapshot verificato.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Genera snapshot e artifact senza commit, push, tag o release.",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        help="Snapshot precedente da usare per i controlli di regressione.",
    )
    parser.add_argument(
        "--smoke-test",
        action="store_true",
        help="Dry-run campionato: tutte le collezioni, massimo 1.000 XML per archivio.",
    )
    parser.add_argument(
        "--download-cache",
        type=Path,
        help="Cache persistente degli ZIP, separata per collezione, formato e data upstream.",
    )
    parser.add_argument(
        "--check-upstream",
        action="store_true",
        help="Controlla le edizioni Normattiva senza scaricare o pubblicare.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Modalità container: valida la configurazione, esegue uno snapshot ed esce.",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help=(
            "Modalità container: controlla le edizioni secondo RUN_DAYS e RUN_AT ed esegue "
            "snapshot finché il processo viene terminato."
        ),
    )
    parser.add_argument(
        "root_path",
        nargs="?",
        help="Cartella di lavoro temporanea. Se omessa usa ROOT_PATH o chiede in console.",
    )
    args = parser.parse_args(args_in)
    if args.smoke_test and not args.dry_run:
        parser.error("--smoke-test richiede --dry-run")
    if args.smoke_test and args.baseline:
        parser.error("--smoke-test non può usare --baseline")
    if args.check_upstream and (args.dry_run or args.smoke_test or args.baseline):
        parser.error("--check-upstream non usa --dry-run, --smoke-test o --baseline")
    if args.once or args.loop:
        if args.dry_run or args.smoke_test or args.baseline or args.check_upstream:
            parser.error(
                "--once e --loop non si combinano con --dry-run, --smoke-test, "
                "--baseline o --check-upstream"
            )
    from .config import EXTRACTION_BUFFER_PATH, PUBLISH_TARGET, logger

    root_path = args.root_path if args.root_path is not None else os.getenv("ROOT_PATH", "")
    root_path = root_path.strip()
    if not root_path:
        root_path = (EXTRACTION_BUFFER_PATH or "").strip()
    if not root_path:
        parser.error("Specifica root_path o imposta ROOT_PATH / EXTRACTION_BUFFER_PATH.")
    if args.check_upstream:
        from .pipeline import upstream_collections_are_cached as check_cache

        cache_root = args.download_cache or Path(root_path) / "download-cache"
        raise SystemExit(0 if (upstream_collections_are_cached or check_cache)(cache_root) else 1)
    if args.once or args.loop:
        from .runner import run_loop, run_once

        cache_root = args.download_cache or Path(
            os.getenv("DOWNLOAD_CACHE_PATH") or (Path(root_path) / "download-cache")
        )
        if args.loop:
            run_loop(root_path, cache_root)
        else:
            run_once(root_path, cache_root)
        return

    logger.info("Root path: %s", root_path)
    gh = None
    if not args.dry_run and PUBLISH_TARGET == "github":
        from .github_client import github_client as connect, verify_github_session as verify_session

        gh = (github_client or connect)()
        (verify_github_session or verify_session)(gh)
    from .pipeline import extract_and_push as publish_snapshot

    output = (extract_and_push or publish_snapshot)(
        root_path,
        gh,
        dry_run=args.dry_run,
        baseline=args.baseline,
        smoke_test=args.smoke_test,
        download_cache=args.download_cache,
    )
    if args.dry_run:
        logger.info("Snapshot e artifact conservati in %s", output)
    logger.info("Done")


if __name__ == "__main__":
    main()
