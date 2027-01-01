INSERT INTO merchants (id, name, api_key_hash)
VALUES
    ('11111111-1111-1111-1111-111111111111', 'Local Store A',
     decode('fd7f1b2f33389762f59bb752160ce08ba91053a8e835bf0a636c7f7b94106dbf', 'hex')),
    ('22222222-2222-2222-2222-222222222222', 'Local Store B',
     decode('37fae75b78807e505bf8e4e4b8f9060e0b6e1e5b83efb5e819b03723607cd91a', 'hex'))
ON CONFLICT (id) DO UPDATE
    SET name = EXCLUDED.name,
        api_key_hash = EXCLUDED.api_key_hash;
