CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS author (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    first_name VARCHAR(255) NOT NULL,
    last_name VARCHAR(255) NOT NULL
);

CREATE INDEX first_name_idx ON author (first_name);
CREATE INDEX last_name_idx ON author (last_name);

CREATE TABLE IF NOT EXISTS book (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    author_id UUID REFERENCES author(id),
    title VARCHAR(255) NOT NULL,
    body TEXT,
    summary TEXT
);

CREATE INDEX title_idx ON book (title);