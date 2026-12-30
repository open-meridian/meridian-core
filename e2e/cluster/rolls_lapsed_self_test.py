"""The cases of a published writer whose Lease lapsed under its seat take
(rolls_published.py, `Published.lapsed`; the decisions log, 2026-12-26,
"CONSENSUS 1226x"), and of one whose take did not reach its database
(UNREACHED, below). Run by `rollout.py --self-test`, beside
rolls_self_test.py, which is at its size.

The lines are PR CI 52049036432's (the ha upgrade job, 160941849521), the
rollback: instrument-79cdbd7846-d76lp, of the published release 0.1.1011,
said it held the Lease at 03:54:42.62 as the database's primary changed,
renewed nothing while its seat take waited, and was refused its seat at
03:54:50.17 for instrument-79cdbd7846-fxjcp's, which had said it held the
Lease at 03:54:49.22, 6.6 s after; d76lp ended with exit 1. The watch's
look 63 s into the roll saw it restarted and fxjcp holding, three pods of
the database's set replaced.
"""

import rolls
import rolls_published
from rolls_self_test import FULL, OURS, THEIRS, database, driven, pod, upgraded

WHO, OTHER = f"{FULL}-instrument-79cdbd7846-d76lp", f"{FULL}-instrument-79cdbd7846-fxjcp"
HELD = ("2026-12-27T03:54:42.623487039Z 2026-12-27T03:54:42.623037Z  INFO meridian_member::member::standing: this "
        "member holds the lease: taking the writer's partitions over component=\"instrument\" "
        f"member={WHO}")
POOL = "2026-12-27T03:54:44.888527588Z 2026-12-27T03:54:44.888411Z ERROR r2d2: error connecting to server"
TIMELINE = ("2026-12-27T03:54:46.520111705Z 2026-12-27T03:54:46.519808Z  WARN meridian_changes::timeline: a connection "
            "reached the database on a new timeline: the writer raises its epoch before it commits there "
            "was=\"7723826147574571036/00000005\" now=\"7723826147574571036/00000006\"")
ANSWERED = ("2026-12-27T03:54:49.885935005Z 2026-12-27T03:54:49.885826Z  INFO meridian_member::floor: the control "
            "database's identity is answered: its seats are taken at this generation or above "
            "identity=\"7723826147574571036/00000006\" generation=7")
GAVE = ("2026-12-27T03:54:50.170824264Z 2026-12-27T03:54:50.170549Z  WARN meridian_member::member: its seat take was "
        "refused: giving its lease back before it ends component=\"instrument\"")
CLOSED = "2026-12-27T03:54:50.248548823Z 2026-12-27T03:54:50.248440Z  INFO async_nats: event: closed"
ENDED = ("2026-12-27T03:54:50.375645405Z 2026-12-27T03:54:50.375544Z ERROR meridian_instrument: instrument took "
         "nothing: its seat instrument/0 was not taken through the ownership record: seat take refused: the seat "
         f"instrument/0 is {OTHER}_18f50003d23f9bf2@185 now, not the none@148 this take read; another took it")
LAPSED = [HELD, POOL, TIMELINE, ANSWERED, GAVE, CLOSED, ENDED]
# The member the record named, by its own words.
THEIRS_HELD = ("2026-12-27T03:54:49.219055917Z 2026-12-27T03:54:49.218913Z  INFO meridian_member::member::standing: "
               "this member holds the lease: taking the writer's partitions over component=\"instrument\" "
               f"member={OTHER}")
SEATED = ("2026-12-27T03:54:50.129333122Z 2026-12-27T03:54:50.128710Z  INFO meridian_member::member: took the seat "
          "through the ownership record component=\"instrument\" generation=7 epoch=185 items=0")
# The look that saw the restart, 63 s into a roll watched from 03:53:50.9.
LOOKED = rolls.said_at("2026-12-27T03:54:53.900Z ")
LAST = rolls_published.LACKING


def said_at(line, time):
    """`line` as kubectl would stamp it had it been said at `time` of that
    day's 03:54, its own words as they are."""
    return f"2026-12-27T03:54:{time}Z {line.split(' ', 1)[1]}"


def of(component, seat, lines, who=WHO, other=OTHER):
    """The instrument's `lines` as another store's member words them: the
    member crate's, with the component and its seat filled in."""
    return [line.replace(who, who.replace("instrument", component)).replace(other, other.replace("instrument", component))
            .replace("meridian_instrument", f"meridian_{component}").replace("instrument/0", seat)
            .replace("instrument took nothing", f"{component} took nothing")
            .replace('component="instrument"', f'component="{component}"') for line in lines]


def judged(said=LAPSED, theirs=(THEIRS_HELD, SEATED), version=LAST, again=3, ended=1, component="instrument",
           who=WHO, other=OTHER, holder=None, at=LOOKED, seen=True, first=()):
    """`(why it is a fault, the allowed lines)` of the restart as
    `Published` judges it: `again` pods of the database's set replaced, the
    look at `at` seeing `holder` (the member named, where none is given)
    hold the Lease, `theirs` that member's last lines; `seen` false and the
    watch hands nothing over; `first` an earlier restart of the store's,
    judged before it."""
    pods = {who: {"component": component}, other: {"component": component},
            f"{FULL}-street-5455c55cfc-9bv5g": {"component": "street"}}
    published = rolls_published.Published(
        version, {"database": [f"database-{n}" for n in range(again)], "broker": []}, (component,), lambda line: False,
        seen=(pods, lambda name: list(theirs) if name == other else [],
              lambda asked, when: (other if holder is None else holder) if asked == component else "") if seen else None)
    for before in first:
        published.restart(component, {"who": f"{FULL}-{component}-old-1", "container": component, "exit": 1, "by": 1,
                                      "at": at - 5, "said": list(before)})
    why = published.restart(component, {"who": who, "container": component, "exit": ended, "by": 1, "at": at,
                                        "said": list(said)})
    return why, published.allowed[len(first):]


def rolled(said=LAPSED, theirs=(THEIRS_HELD, SEATED), image=THEIRS, after=OTHER, component="instrument", who=WHO,
           other=OTHER):
    """The rollback through `Rolls`, a look a second from 03:54:47: `who`
    holding its store's Lease, then seen restarted with exit 1, `after`
    holding, at the look of 03:54:51; the database's three pods replaced."""
    def pods(restarts=0, again=()):
        return [pod(who, image, restarts=restarts, ended=1 if restarts else None, component=component),
                pod(other, THEIRS, component=component), *upgraded(), *database(*again)]
    looks = [(pods(), {component: who})] * 4 + [(pods(1, (0, 1, 2)), {component: after})] * 2
    return driven(looks, before=[(who, list(said))], said={other: [(0, line) for line in theirs]}, published=LAST,
                  leased=(component,), stepping=(component,), upgrade=True,
                  began=rolls.said_at("2026-12-27T03:54:47.000Z "))[0]


def restarted(s):
    return [what for what in s.failed() if "no container of the runtime restarted" in what]


def a_published_writer_whose_lease_lapsed_under_its_seat_take_is_allowed_by_name(holds):
    """The red run's end, through `Rolls` and by `Published` itself: allowed
    with its line, for any store, counted with the database's."""
    s = rolled()
    told = [note for note in s.noted if "allowed, for the published release alone" in note and WHO in note]
    holds(restarted(s) == [] and len(told) == 1 and "instrument took nothing" in told[0] and LAST in told[0]
          and "1 of at most 3 of the instrument in this roll for the database's" in told[0]
          and f"refused 7.5s after it took it, {OTHER} saying it held the Lease 6.6s after" in told[0], True,
          f"the red run's rollback: d76lp's end is allowed, 1 of at most 3, and said with its seconds ({s.failed()} {told})")
    why, allowed = judged()
    holds(why == "" and len(allowed) == 1 and "1 of at most 3" in allowed[0], True,
          f"and by the allowance itself, from the lines alone ({why} {allowed})")
    # Every store's: the words are the member crate's, the component and its seat filled in.
    lake, old, new = of("lake", "lake/1", LAPSED), WHO.replace("instrument", "lake"), OTHER.replace("instrument", "lake")
    s = rolled(said=lake, theirs=of("lake", "lake/1", [THEIRS_HELD, SEATED]), component="lake", who=old, other=new, after=new)
    told = [note for note in s.noted if "allowed, for the published release alone" in note and old in note]
    holds(restarted(s) == [] and len(told) == 1 and "its seat lake/1 was not taken" in told[0]
          and "of the lake in this roll for the database's" in told[0], True,
          f"another store's writer, the lake's group 1, ending the same way is allowed ({s.failed()} {told})")
    # The named member's own word not read: allowed on the floor, and said.
    for what, theirs in (("no line of the named member read", ()), ("its lines holding no word of its Lease", (SEATED,))):
        why, allowed = judged(theirs=theirs)
        holds(why == "" and f"{OTHER}'s own word that it held the Lease not read" in allowed[0], True,
              f"{what}: allowed by its own seconds, and the line says what was not read ({why} {allowed})")
    # From its LAST word that it holds the Lease: a seat of an earlier grant is not this one's.
    earlier = [said_at(HELD, "30.000000000"), said_at(SEATED, "31.000000000"), *LAPSED]
    holds(judged(said=earlier)[0] == "", True, "a seat it took under an earlier grant of the Lease does not count against this one")


def a_refused_seat_take_not_shown_to_be_a_lapsed_lease_stays_a_fault(holds):
    """Each term planted broken: a fault, said by its own reason."""
    def red(why, *said):
        return bool(why) and all(each in why for each in said)
    late = said_at(HELD, "45.200000000")
    for what, how, said in (
            ("refused 5 s after it took the Lease", {"said": [late, *LAPSED[1:]]}, "inside the Lease's 6s"),
            ("refused late, counted from its last word that it holds the Lease, 5 s before",
             {"said": [HELD, POOL, late, TIMELINE, GAVE, ENDED]}, "inside the Lease's 6s"),
            ("a seat of its own taken after its Lease", {"said": [HELD, POOL, SEATED, GAVE, ENDED]}, "took no seat"),
            ("no word that it held the Lease", {"said": LAPSED[1:]}, "did not say it held the Lease"),
            ("no word that it gave its Lease back", {"said": [HELD, POOL, TIMELINE, ENDED]}, "gave its Lease back"),
            ("the member named itself", {"other": WHO}, "is not another pod of the instrument"),
            ("the member named a pod of another store",
             {"said": [*LAPSED[:-1], ENDED.replace(OTHER, f"{FULL}-street-5455c55cfc-9bv5g")]},
             "is not another pod of the instrument"),
            ("the member named a pod the roll never saw", {"said": [*LAPSED[:-1], ENDED.replace("fxjcp", "zzzzz")]},
             "is not another pod of the instrument"),
            ("no pod of the database's set replaced", {"again": 0}, "no pod of the database's set replaced"),
            ("nothing said of the database between its take and the refusal", {"said": [HELD, ANSWERED, GAVE, CLOSED, ENDED]},
             "nothing of the database"),
            ("the database's cut said only before its take", {"said": [POOL, TIMELINE, HELD, GAVE, ENDED]},
             "nothing of the database"),
            ("the later look seeing another pod hold the Lease", {"holder": f"{FULL}-instrument-79cdbd7846-zzzzz"},
             "zzzzz hold the Lease"),
            ("the later look seeing nobody hold the Lease", {"holder": ""}, "saw nobody hold the Lease"),
            ("no look after it ended", {"at": rolls.said_at("2026-12-27T03:54:50.000Z ")}, "no look after it ended"),
            ("nothing of the roll handed over", {"seen": False}, "is not another pod"),
            ("the named member's own word of its Lease under 6 s after",
             {"theirs": [said_at(THEIRS_HELD, "47.100000000"), SEATED]}, "4.5s after this one did", ),
            ("its lines carrying no time", {"said": [line.split(" ", 2)[2].lstrip() for line in LAPSED]}, "carry no time"),
            ("a second such end with one database pod replaced, after one cut off",
             {"again": 1, "first": [[HELD.replace(WHO, "old-1"), POOL.replace("r2d2", "meridian_instrument")]]},
             "1 of the instrument allowed already")):
        why, allowed = judged(**how)
        holds(red(why, said) and allowed == [], True, f"planted: {what} fails, and says why ({why!r} {allowed})")
    # Ends that are not this one: the generic fault, nothing allowed.
    mine = ENDED.replace("not the none@148 this take read", "not this member's")
    for what, how in (("exit 75 with these words", {"ended": 75}),
                      ("the error said by the member crate", {"said": [*LAPSED[:-1], ENDED.replace("meridian_instrument", "meridian_member")]}),
                      ("a re-take's refusal (seat.rs, \"not this member's\")", {"said": [*LAPSED[:-1], mine]}),
                      ("another error after the refusal", {"said": [*LAPSED, said_at(POOL, "50.400000000")]})):
        why, allowed = judged(**how)
        holds(red(why, "is not shown to be") and allowed == [], True, f"planted: {what} fails ({why!r} {allowed})")
    major, minor, build = LAST.split(".")
    for version, said in ((f"{major}.{minor}.{int(build) + 1}", "LACKING"), ("", "is not known")):
        why, allowed = judged(version=version)
        holds(red(why, said) and allowed == [], True, f"planted: at chart {version!r} it fails ({why!r})")
    # Through `Rolls`: what the watch hands over is what is judged, and the image gate holds for this end too.
    for what, how, said in (("the look after seeing a third pod hold the Lease", {"after": "instrument-old-3"}, "hold the Lease, not"),
                            ("the look after seeing nobody hold it", {"after": ""}, "saw nobody hold the Lease"),
                            ("the named member's take 4.5 s after, as the watch read it",
                             {"theirs": [said_at(THEIRS_HELD, "47.100000000")]}, "two holders in one Lease"),
                            ("the same lines from a pod of this checkout's image", {"image": OURS},
                             "no container restarts in this roll")):
        s = rolled(**how)
        holds(len(restarted(s)) == 1 and said in restarted(s)[0]
              and not any("allowed, for the published release alone" in note for note in s.noted), True,
              f"planted, through the roll: {what} fails ({s.failed()} {s.noted})")


# The merge queue's run 52539617371 (the ha upgrade job, 162560261861), the
# rollback: bor-594df78d77-gq668, of the published release 0.1.1048, took the
# Lease while the database's set was replaced, and ended 6.2 s after.
BOOK = f"{FULL}-bor-594df78d77-gq668"
BOOK_HELD = ("2026-12-29T14:46:00.363311512Z 2026-12-29T14:46:00.361510Z  INFO meridian_member::member::standing: this "
             f"member holds the lease: taking the writer's partitions over component=\"bor\" member={BOOK}")
BOOK_POOL = "2026-12-29T14:46:04.911504429Z 2026-12-29T14:46:04.911370Z ERROR r2d2: error performing TLS handshake"
BOOK_CLOSED = "2026-12-29T14:46:06.240231719Z 2026-12-29T14:46:06.239782Z  INFO async_nats: event: closed"
BOOK_SEATED = ("2026-12-29T14:46:02.000000000Z 2026-12-29T14:46:02.000000Z  INFO meridian_member::member: took the seat "
               "through the ownership record component=\"bor\" generation=7 epoch=185 items=0")
UNREACHED = ("2026-12-29T14:46:06.568866760Z 2026-12-29T14:46:06.568609Z ERROR meridian_bor: bor took nothing: its "
             "store's database is not reached, and a seat is taken only while it is: the book's database: the book is "
             "unavailable: the book's database does not answer: ask again")
TOOK_NOTHING = [BOOK_HELD, BOOK_POOL, BOOK_CLOSED, UNREACHED]


def a_published_writer_whose_take_did_not_reach_its_database_is_allowed_by_name(holds):
    """The red run's end is allowed with its line, for any store's writer;
    each term planted broken is a fault, and so is this checkout's own."""
    def book(said=TOOK_NOTHING, **how):
        return judged(said=said, **{"component": "bor", "who": BOOK, **how})
    why, allowed = book()
    holds(why == "" and len(allowed) == 1 and "1 of at most 3 of the bor in this roll for the database's" in allowed[0]
          and "does not answer: ask again" in allowed[0], True, f"the red run's end is allowed, and said ({why!r} {allowed})")
    lake = [line.replace("bor", "lake").replace("the book", "the lake") for line in TOOK_NOTHING]
    why, allowed = judged(said=lake, component="lake", who=BOOK.replace("bor", "lake"))
    holds(why == "" and len(allowed) == 1, True, f"and the lake's, run 52250208980's end ({why!r} {allowed})")
    earlier = [BOOK_HELD, BOOK_SEATED, *TOOK_NOTHING]
    holds(book(said=earlier)[0] == "", True, "a seat it took under an earlier grant of the Lease does not count against this one")
    ours = UNREACHED.replace("is not reached, and a seat is taken only while it is",
                             "did not answer in a way it can go on, and a seat is taken only once it does")
    major, minor, build = LAST.split(".")
    for what, how, said in (
            ("with a seat of its own after its Lease", {"said": [BOOK_HELD, BOOK_SEATED, UNREACHED]}, "is not shown to be"),
            ("with no word that it held the Lease", {"said": [BOOK_POOL, UNREACHED]}, "is not shown to be"),
            ("in the words this checkout has for it", {"said": [BOOK_HELD, ours]}, "is not shown to be"),
            ("of a database that did answer, refusing",
             {"said": [BOOK_HELD, UNREACHED.replace("does not answer: ask again", "refused")]}, "is not shown to be"),
            ("with another error after it", {"said": [*TOOK_NOTHING, "ERROR meridian_bor: another cause"]}, "is not shown to be"),
            ("said by another than its own binary",
             {"said": [BOOK_HELD, UNREACHED.replace("meridian_bor", "meridian_member")]}, "is not shown to be"),
            ("with exit 75", {"ended": 75}, "is not shown to be"),
            ("with no pod of the database's set replaced", {"again": 0}, "no pod of the database's set replaced"),
            ("past the database pods replaced", {"again": 1, "first": [TOOK_NOTHING]}, "1 of the bor allowed already"),
            ("at a newer chart", {"version": f"{major}.{minor}.{int(build) + 1}"}, "LACKING")):
        why, allowed = book(**how)
        holds(said in why and allowed == [], True, f"planted: this end {what} fails, and says why ({why!r} {allowed})")
    for what, image, red in (("of the published release", THEIRS, 0), ("of this checkout's image", OURS, 1)):
        s = rolled(said=TOOK_NOTHING, image=image, component="bor", who=BOOK, other=f"{FULL}-bor-594df78d77-v8zqh",
                   after=f"{FULL}-bor-594df78d77-v8zqh")
        holds(len(restarted(s)), red, f"through the roll: the same lines {what} ({s.failed()})")


def self_test(holds):
    a_published_writer_whose_lease_lapsed_under_its_seat_take_is_allowed_by_name(holds)
    a_refused_seat_take_not_shown_to_be_a_lapsed_lease_stays_a_fault(holds)
    a_published_writer_whose_take_did_not_reach_its_database_is_allowed_by_name(holds)
