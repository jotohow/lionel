import pandas as pd
import pulp

from ..core.base_selector import BaseSelector
from .xi_selector import XISelector
from .xv_selector import XVSelector


class XIFirstSelector(BaseSelector):
    """Select an optimal starting XI (and captain) first, then complete the 15-player squad.

    Unlike ``XVSelector`` followed by ``XISelector`` (which optimizes the full 15-player
    squad before picking the starting XI), this selector:
      1) Maximizes starting XI + captain predicted points subject to there existing a valid
         4-player bench completing a legal 15-player FPL squad (exact position counts,
         max players per team, and total budget).
      2) Locks the chosen XI and selects the highest-scoring feasible 4-player bench.

    Sets ``xv``, ``xi``, and ``captain`` columns (0/1) on ``candidate_df`` and returns it.
    """

    XV_POS_CONSTRAINTS = XVSelector.POS_CONSTRAINTS
    XI_POS_CONSTRAINTS = XISelector.POS_CONSTRAINTS
    MAX_PER_TEAM = XVSelector.MAX_PER_TEAM

    def __init__(
        self,
        candidate_df: pd.DataFrame,
        pred_var: str = "predicted_points",
        budget: float = 1000.0,
    ):
        super().__init__(candidate_df)
        self.pred_var = pred_var
        self.budget = budget

        if self.pred_var not in self.candidate_df.columns:
            raise ValueError(f"'{self.pred_var}' not found in candidate_df columns.")
        if "price" not in self.candidate_df.columns:
            raise ValueError("'price' column is required for budget constraints.")
        if "team" not in self.candidate_df.columns:
            raise ValueError("'team' column is required for max-team constraints.")
        if "position" not in self.candidate_df.columns:
            raise ValueError("'position' column is required for position constraints.")

        # self.decision_vars represent starting XI membership (xi_i)
        self.squad_vars = [pulp.LpVariable(f"xv_{i}", cat=pulp.LpBinary) for i in range(self.num_players)]
        self.captain_vars = [pulp.LpVariable(f"capt_{i}", cat=pulp.LpBinary) for i in range(self.num_players)]

        # Step 1 objective: maximize starting XI + captain predicted points only
        self.set_objective_function(self._objective_xi_with_captain)

        # Starting XI constraints
        self.add_constraint(self._constraint_xi_size)
        self.add_constraint(self._constraint_xi_positions)
        self.add_constraint(self._constraint_exactly_one_captain)
        self.add_constraint(self._constraint_captain_in_xi)

        # Feasibility constraints ensuring a valid 4-player bench completes the XV squad
        self.add_constraint(self._constraint_xi_subset_of_xv)
        self.add_constraint(self._constraint_xv_size)
        self.add_constraint(self._constraint_xv_positions)
        self.add_constraint(self._constraint_xv_max_team)
        self.add_constraint(self._constraint_xv_budget)

    def _objective_xi_with_captain(self, candidate_df, decision_vars):
        """Maximize predicted points of the starting XI plus an extra share for the captain."""
        return pulp.lpSum(
            (decision_vars[i] + self.captain_vars[i]) * candidate_df.iloc[i][self.pred_var]
            for i in range(self.num_players)
        )

    def _constraint_xi_size(self, candidate_df, decision_vars):
        return pulp.lpSum(decision_vars) == 11

    def _constraint_xi_positions(self, candidate_df, decision_vars):
        constraints = []
        for pos, (min_pos, max_pos) in self.XI_POS_CONSTRAINTS.items():
            pos_positions = self._positions_for("position", pos)
            constraints.append(pulp.lpSum(decision_vars[j] for j in pos_positions) >= min_pos)
            constraints.append(pulp.lpSum(decision_vars[j] for j in pos_positions) <= max_pos)
        return constraints

    def _constraint_exactly_one_captain(self, candidate_df, decision_vars):
        return pulp.lpSum(self.captain_vars) == 1

    def _constraint_captain_in_xi(self, candidate_df, decision_vars):
        return [decision_vars[i] - self.captain_vars[i] >= 0 for i in range(self.num_players)]

    def _constraint_xi_subset_of_xv(self, candidate_df, decision_vars):
        return [self.squad_vars[i] - decision_vars[i] >= 0 for i in range(self.num_players)]

    def _constraint_xv_size(self, candidate_df, decision_vars):
        return pulp.lpSum(self.squad_vars) == 15

    def _constraint_xv_positions(self, candidate_df, decision_vars):
        constraints = []
        for pos, required_count in self.XV_POS_CONSTRAINTS.items():
            pos_positions = self._positions_for("position", pos)
            constraints.append(pulp.lpSum(self.squad_vars[j] for j in pos_positions) == required_count)
        return constraints

    def _constraint_xv_max_team(self, candidate_df, decision_vars):
        constraints = []
        for team in candidate_df["team"].unique():
            team_positions = self._positions_for("team", team)
            constraints.append(pulp.lpSum(self.squad_vars[j] for j in team_positions) <= self.MAX_PER_TEAM)
        return constraints

    def _constraint_xv_budget(self, candidate_df, decision_vars):
        return (
            pulp.lpSum(self.squad_vars[i] * candidate_df.iloc[i]["price"] for i in range(self.num_players))
            <= self.budget
        )

    def _positions_for(self, column: str, value) -> list[int]:
        labels = self.candidate_df.index[self.candidate_df[column] == value].tolist()
        return [self.candidate_df.index.get_loc(label) for label in labels]

    def _select_bench(self, xi_indices: list[int]) -> list[int]:
        """Select the highest-scoring feasible 4-player bench for the locked starting XI."""
        xi_set = set(xi_indices)
        bench_candidates = [i for i in range(self.num_players) if i not in xi_set]
        bench_vars = {i: pulp.LpVariable(f"bench_{i}", cat=pulp.LpBinary) for i in bench_candidates}

        bench_problem = pulp.LpProblem("XIFirstBenchProblem", pulp.LpMaximize)
        bench_problem.setObjective(
            pulp.lpSum(bench_vars[i] * self.candidate_df.iloc[i][self.pred_var] for i in bench_candidates)
        )

        # Remaining budget after locking the XI
        xi_cost = sum(self.candidate_df.iloc[i]["price"] for i in xi_indices)
        bench_problem.addConstraint(
            pulp.lpSum(bench_vars[i] * self.candidate_df.iloc[i]["price"] for i in bench_candidates)
            <= self.budget - xi_cost
        )

        # Remaining position slots
        xi_df = self.candidate_df.iloc[xi_indices]
        for pos, required_count in self.XV_POS_CONSTRAINTS.items():
            remaining = required_count - int((xi_df["position"] == pos).sum())
            pos_bench = [i for i in bench_candidates if self.candidate_df.iloc[i]["position"] == pos]
            bench_problem.addConstraint(pulp.lpSum(bench_vars[i] for i in pos_bench) == remaining)

        # Remaining per-team slots
        for team in self.candidate_df["team"].unique():
            used = int((xi_df["team"] == team).sum())
            remaining_team = self.MAX_PER_TEAM - used
            team_bench = [i for i in bench_candidates if self.candidate_df.iloc[i]["team"] == team]
            if team_bench:
                bench_problem.addConstraint(pulp.lpSum(bench_vars[i] for i in team_bench) <= remaining_team)

        bench_problem.solve(pulp.PULP_CBC_CMD(msg=0))
        if bench_problem.status != pulp.LpStatusOptimal:
            raise ValueError("No feasible bench satisfies the given constraints for the selected XI.")

        return [i for i in bench_candidates if pulp.value(bench_vars[i]) == 1]

    def select(self):
        """Solve XI-first optimization and mark ``xv``, ``xi``, and ``captain`` columns."""
        if self.objective_func is None:
            raise ValueError("No objective function has been set. Call set_objective_function() first.")

        # Step 1: pick starting XI + captain (with feasibility of a legal 15-player squad)
        self.problem.setObjective(self.objective_func(self.candidate_df, self.decision_vars))
        for cfunc in self.custom_constraints:
            constraints = cfunc(self.candidate_df, self.decision_vars)
            if isinstance(constraints, list):
                for con in constraints:
                    self.problem.addConstraint(con)
            else:
                self.problem.addConstraint(constraints)

        self.problem.solve(pulp.PULP_CBC_CMD(msg=0))
        if self.problem.status != pulp.LpStatusOptimal:
            raise ValueError("No feasible XI-first squad satisfies the given constraints.")

        xi_indices = [i for i in range(self.num_players) if pulp.value(self.decision_vars[i]) == 1]
        captain_indices = [i for i in range(self.num_players) if pulp.value(self.captain_vars[i]) == 1]

        # Step 2: lock XI and optimize the 4 remaining bench spots
        bench_indices = self._select_bench(xi_indices)
        xv_indices = xi_indices + bench_indices

        xi_labels = self.candidate_df.index[xi_indices]
        xv_labels = self.candidate_df.index[xv_indices]
        captain_labels = self.candidate_df.index[captain_indices]

        self.candidate_df["xv"] = 0
        self.candidate_df.loc[xv_labels, "xv"] = 1
        self.candidate_df["xi"] = 0
        self.candidate_df.loc[xi_labels, "xi"] = 1
        self.candidate_df["captain"] = 0
        self.candidate_df.loc[captain_labels, "captain"] = 1

        self.selected_df = self.candidate_df.loc[xv_labels].copy()
        return self.candidate_df
