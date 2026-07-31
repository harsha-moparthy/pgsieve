package pgtest

// Schema is the demo domain used by tests and benchmarks: users see the
// projects they are members of and the tasks of those projects.
// REPLICA IDENTITY FULL makes updates/deletes carry the full old row, which
// the engine needs to compute visibility transitions.
const Schema = `
CREATE TABLE projects (
    id   bigint PRIMARY KEY,
    name text NOT NULL
);
CREATE TABLE project_members (
    project_id bigint NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    user_id    text   NOT NULL,
    PRIMARY KEY (project_id, user_id)
);
CREATE TABLE tasks (
    id         bigint PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    title      text   NOT NULL,
    status     text   NOT NULL DEFAULT 'open'
);
ALTER TABLE projects        REPLICA IDENTITY FULL;
ALTER TABLE project_members REPLICA IDENTITY FULL;
ALTER TABLE tasks           REPLICA IDENTITY FULL;
CREATE PUBLICATION pgsieve_pub FOR TABLE projects, project_members, tasks;
`
