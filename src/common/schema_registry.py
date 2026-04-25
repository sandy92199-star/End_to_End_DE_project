def validate_schema(df, expected_cols):
    incoming = set(df.columns)
    expected = set(expected_cols)

    missing = expected - incoming

    if missing:
        raise Exception(f"Schema validation failed. Missing columns: {missing}")