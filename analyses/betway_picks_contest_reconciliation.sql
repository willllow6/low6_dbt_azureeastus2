-- Reconciles betway_picks scoring for the given contest titles, at user x contest grain:
--   picks       : user_selections.points_earned, and expected points recomputed from
--                 options.is_correct x questions.points (tiebreaker scores 0)
--   entries     : betway_picks__entries.points (dbt mart)
--   leaderboard : pickem_leaderboards.points (platform contest leaderboard)
-- A title can exist in several leagues (ca / ca-ab / ca-on), so each league's contest is checked.
-- Run: dbt show -s analyses/betway_picks_contest_reconciliation.sql --limit 10000

{% set contest_titles = ['NHL November 24', 'EPL September 12'] %}

with

contests as (

    select
        pickems.id as contest_id,
        pickems.title_en as contest_title,
        pickems.contest_type,
        pickems.pickem_status,
        pickems.scored as is_scored,
        leagues.code as league_code
    from {{ source('betway_picks', 'pickems') }} as pickems
    left join {{ source('betway_picks', 'leagues') }} as leagues
        on pickems.league_id = leagues.id
    where pickems.title_en in ('{{ contest_titles | join("', '") }}')

),

questions as (

    select
        id as question_id,
        pickem_id as contest_id,
        question_type,
        points as question_points
    from {{ source('betway_picks', 'questions') }}
    where pickem_id in (select contest_id from contests)

),

options as (

    select
        id as option_id,
        question_id,
        is_correct
    from {{ source('betway_picks', 'options') }}
    where question_id in (select question_id from questions)

),

selections as (

    select
        id as selection_id,
        user_id,
        pickem_id as contest_id,
        question_id,
        option_id,
        points_earned
    from {{ source('betway_picks', 'user_selections') }}
    where pickem_id in (select contest_id from contests)

),

entries as (

    select
        contest_id,
        user_id,
        points as entry_points
    from {{ ref('betway_picks__entries') }}
    where contest_id in (select contest_id from contests)

),

leaderboard as (

    select
        pickem_id as contest_id,
        user_id,
        count(*) as leaderboard_rows,
        sum(points) as leaderboard_points,
        min(rank) as leaderboard_rank
    from {{ source('betway_picks', 'pickem_leaderboards') }}
    where pickem_id in (select contest_id from contests)
    group by 1, 2

),

-- one row per pick, with the points it should have earned
picks_scored as (

    select
        selections.selection_id,
        selections.user_id,
        selections.contest_id,
        selections.question_id,
        questions.question_type,
        options.is_correct,
        coalesce(selections.points_earned, 0) as points_earned,
        case
            when questions.question_type = 'tiebreaker' then 0
            when options.is_correct then questions.question_points
            else 0
        end as points_expected
    from selections
    left join questions
        on selections.question_id = questions.question_id
    left join options
        on selections.option_id = options.option_id
        and selections.question_id = options.question_id

),

picks as (

    select
        contest_id,
        user_id,
        count(*) as picks,
        count(distinct question_id) as questions_answered,
        count_if(question_type <> 'tiebreaker') as team_picks,
        count_if(is_correct) as correct_picks,
        sum(points_earned) as pick_points_earned,
        sum(points_expected) as pick_points_expected,
        count_if(points_earned <> points_expected) as picks_mis_scored
    from picks_scored
    group by 1, 2

),

users as (

    select contest_id, user_id from picks
    union
    select contest_id, user_id from entries
    union
    select contest_id, user_id from leaderboard

),

compared as (

    select
        contests.contest_title,
        contests.league_code,
        contests.contest_type,
        contests.pickem_status,
        contests.is_scored,
        users.contest_id,
        users.user_id,

        picks.picks,
        picks.questions_answered,
        picks.team_picks,
        picks.correct_picks,
        picks.picks_mis_scored,
        picks.pick_points_expected,
        picks.pick_points_earned,
        entries.entry_points,
        leaderboard.leaderboard_points,
        leaderboard.leaderboard_rank,
        leaderboard.leaderboard_rows,

        array_to_string(array_construct_compact(
            iff(picks.user_id is null, 'no picks', null),
            iff(entries.user_id is null, 'no entry', null),
            iff(leaderboard.user_id is null, 'not on leaderboard', null),
            iff(leaderboard.leaderboard_rows > 1, 'duplicate leaderboard rows', null),
            iff(picks.picks > picks.questions_answered, 'duplicate picks on a question', null),
            iff(picks.picks_mis_scored > 0, 'pick points_earned <> expected', null),
            iff(picks.pick_points_earned <> entries.entry_points, 'picks <> entry', null),
            iff(picks.pick_points_earned <> leaderboard.leaderboard_points, 'picks <> leaderboard', null),
            iff(picks.pick_points_expected <> leaderboard.leaderboard_points, 'expected <> leaderboard', null)
        ), '; ') as issues

    from users
    inner join contests
        on users.contest_id = contests.contest_id
    left join picks
        on users.contest_id = picks.contest_id
        and users.user_id = picks.user_id
    left join entries
        on users.contest_id = entries.contest_id
        and users.user_id = entries.user_id
    left join leaderboard
        on users.contest_id = leaderboard.contest_id
        and users.user_id = leaderboard.user_id

)

select
    contest_title,
    league_code,
    contest_type,
    pickem_status,
    is_scored,
    contest_id,
    user_id,
    picks,
    questions_answered,
    team_picks,
    correct_picks,
    picks_mis_scored,
    pick_points_expected,
    pick_points_earned,
    entry_points,
    leaderboard_points,
    leaderboard_rank,
    leaderboard_rows,
    issues = '' as is_reconciled,
    nullif(issues, '') as issues
from compared
order by is_reconciled, contest_title, league_code, leaderboard_rank
