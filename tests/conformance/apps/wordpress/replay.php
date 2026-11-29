<?php
// Replays statements (one per line; a backslash, a line feed and a carriage
// return written as \\, \n and \r) and prints what the server did with each:
//   ok:<rows returned or affected><TAB><statement>     or     err<TAB><statement>
// The error texts go to stderr.
// Usage: php replay.php host port user password database < statements
mysqli_report(MYSQLI_REPORT_OFF);
[$host, $port, $user, $password, $database] = array_slice($argv, 1);
$db = mysqli_init();
if (!$db->real_connect($host, $user, $password, $database, (int) $port)) {
    fwrite(STDERR, "connect: " . mysqli_connect_error() . "\n");
    exit(2);
}
while (($line = fgets(STDIN)) !== false) {
    $line = rtrim($line, "\n");
    if ($line === '') {
        continue;
    }
    $sql = strtr($line, ['\\\\' => '\\', '\\n' => "\n", '\\r' => "\r"]);
    $result = $db->query($sql);
    if ($result === false) {
        echo "err\t$line\n";
        fwrite(STDERR, $db->errno . " " . $db->error . "\t$line\n");
    } elseif ($result === true) {
        echo "ok:" . $db->affected_rows . "\t$line\n";
    } else {
        echo "ok:" . $result->num_rows . "\t$line\n";
        $result->free();
    }
}
