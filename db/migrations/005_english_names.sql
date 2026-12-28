-- Rename only the unmodified seeded names; preserve user-edited names.
UPDATE pms.accommodation
SET name = replace(name, 'Apartamento ', 'Apartment ')
WHERE name ~ '^Apartamento [0-9][0-9]$';
