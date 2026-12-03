"""Real MCP answers checked against the hand-computed synthetic fixture population."""
import asyncio
from mcp import Client


async def main():
    checks = 0
    async with Client("http://127.0.0.1:8000/mcp") as client:
        for metric, expected in {"evaluated_fixtures": 15, "eligible_fixtures": 4,
                                 "excluded_fixtures": 11, "home_wins": 2, "draws": 1,
                                 "away_wins": 1, "played_goals": 9}.items():
            result = await client.call_tool("get_metric", {"metric": metric})
            assert not result.is_error, result.content
            assert result.structured_content["total"] == expected
            checks += 1
        grouped = await client.call_tool("get_metric", {"metric": "played_goals", "group_by": ["eligibility_state"]})
        assert not grouped.is_error
        assert any(row["value"] is None for row in grouped.structured_content["rows"])
        assert grouped.structured_content["total"] == 9
        checks += 1
        future = await client.call_tool("get_metric", {"metric": "played_goals", "start_date": "2027-01-01"})
        assert not future.is_error and future.structured_content["total"] is None
        checks += 1
        private = await client.call_tool("get_metric", {"metric": "football_outcomes.played_goals"})
        assert private.is_error
        checks += 1
    print(f"{checks} real MCP Gold checks passed")


asyncio.run(main())
