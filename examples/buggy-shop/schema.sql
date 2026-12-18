create table if not exists items (
    id     bigserial primary key,
    name   text not null,
    stock  integer not null
);

create table if not exists orders (
    id       bigserial primary key,
    item_id  bigint not null references items(id),
    buyer    text not null,
    created  timestamptz not null default now()
);

create table if not exists payments (
    id         bigserial primary key,
    order_key  text not null,          -- deliberately not unique
    amount     integer not null,
    created    timestamptz not null default now()
);

-- Written by provider.py, the fake payment provider.
create table if not exists provider_charges (
    id         bigserial primary key,
    order_key  text not null,
    idem_key   text unique,            -- set when the caller sends an Idempotency-Key
    amount     integer not null,
    created    timestamptz not null default now()
);
