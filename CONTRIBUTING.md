# Contributing to S3 ninja

Contributions as issues or pull requests are always welcome. This page lists the few rules we ask you to follow, so
that a pull request can be reviewed and merged quickly.

## Sign off your commits

Please [sign off](https://developercertificate.org) all your commits by adding a line like
`Signed-off-by: Name <email>` at the end of each commit message (`git commit -s` does this for you). With it you state
that you wrote the code, or otherwise have the right to pass it on as open source.

## Declare the use of AI tools

Using AI tools is fine, and we use them ourselves. We ask you to be open about it, as it tells reviewers what to look
for:

- **Commits:** if a commit was written by an AI tool, wholly or in large parts, end its message with a
  `Co-Authored-By` line which names the tool or model and its version, for example
  `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`. Most coding agents add this line on their own.
- **Pull requests:** say in the description that AI tools were used, and which ones. We then add the
  `🤖 AI-Assisted` label.
- **Reviews and comments:** mark a review or comment which an AI tool wrote as such.

You remain the author of your contribution, whatever tool wrote it: please read and understand every line before you
submit it, run the tests, and be ready to answer questions about it. The sign-off covers AI-written code as well.

## Document your code

Declarations which others read without opening the implementation carry Javadoc:

- everything which is visible outside its file, i.e. `public`, `protected` and package-private classes, methods and
  fields
- `private` methods and fields which are not trivial, i.e. whose purpose or rules cannot be told from their name and
  signature alone

Plain getters and setters need no Javadoc, and neither do tests which their name explains. Describe what a method is
for and which rules it follows, not what each of its lines does. Comments inside a method are for the reasons which
the code cannot show.

## Stay faithful to S3

S3 ninja aims to refuse what S3 refuses, and nothing beyond that (see
[How strict is S3 ninja?](README.md#how-strict-is-s3-ninja)). If a change makes S3 ninja accept, refuse or answer
something in a new way, please name the source which shows that S3 behaves like this, such as its documentation or a
recorded answer.

## Run the tests

Add tests for what you change, and run the whole suite before opening a pull request:

```
mvn clean test
```

The tests start S3 ninja on port 9999, which therefore has to be free.
