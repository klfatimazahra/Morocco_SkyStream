SELECT * FROM (
    VALUES
        (1, 'North / Gibraltar', 34.2, 36.0, 'Strait of Gibraltar, Tangier, Nador & Oujda corridor'),
        (2, 'Atlantic Central', 31.5, 34.2, 'Casablanca, Rabat & Fès primary trunk airspace'),
        (3, 'Atlas / South', 27.5, 31.5, 'Marrakech, Agadir, Ouarzazate & High Atlas routes'),
        (4, 'Sahara', 21.3, 27.5, 'Laayoune, Dakhla & West African oceanic/desert corridor')
) AS t(sector_id, sector_name, min_latitude, max_latitude, operational_description)