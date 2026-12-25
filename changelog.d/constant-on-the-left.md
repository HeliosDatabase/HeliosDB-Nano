### Fixed

- A comparison with the constant on the left (`20 < x`) is evaluated as written. In conditions that
  a table scan checks itself it ran as `x < 20`, also in `UPDATE` and `DELETE`.
