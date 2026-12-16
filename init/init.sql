CREATE DATABASE IF NOT EXISTS potter;

CREATE TABLE IF NOT EXISTS potter.books
(
    number UInt16,
    title String,
    original_title String,
    release_date String,
    description String,
    pages UInt16,
    cover_url String
)
ORDER BY number;

CREATE TABLE IF NOT EXISTS potter.characters
(
    full_name String,
    nickname String,
    hogwarts_house String,
    interpreted_by String,
    children Array(String),
    image String,
    birthdate String
)
ORDER BY full_name;

CREATE TABLE IF NOT EXISTS potter.houses
(
    house String,
    emoji String,
    founder String,
    colors Array(String),
    animal String
)
ORDER BY house;

CREATE TABLE IF NOT EXISTS potter.spells
(
    spell String,
    use String
)
ORDER BY spell;