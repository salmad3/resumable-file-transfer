"""Loopback endpoints shared by the readiness monitor and proxy generator."""

BACKENDS = ("c", "go", "rust")


def ports(parser, *, proxy=False):
    names = [*BACKENDS, "metrics"]
    if proxy:
        names.extend(["listen", "refusal", "prometheus"])
    for name in names:
        parser.add_argument(f"--{name}", type=int, required=name != "prometheus")
    args = parser.parse_args()
    numbers = [v for name in names if (v := getattr(args, name)) is not None]
    if len(set(numbers)) != len(numbers) or not all(1 <= n <= 65535 for n in numbers):
        parser.error("supply distinct ports between 1 and 65535")
    return args
