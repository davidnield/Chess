include!("io.rs");
use std::io::BufRead;
fn main() -> Result<()> {
    let a = std::env::args().nth(1).unwrap();
    let p = Path::new(&a);
    let mut data = vec![];
    let mut ids = HashMap::new();
    for line in BufReader::new(fs::File::open(p.join("moves.jsonl"))?).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        let b = from_epd(row[1].as_str().unwrap()).unwrap();
        let id = row[0].as_u64().unwrap();
        ensure!(ids.insert(key(&b), id).is_none());
        for m in row[2].as_array().unwrap() {
            let mv = parse_san(&b, m[1].as_str().unwrap().as_bytes()).unwrap();
            data.push((id, m[0].as_u64().unwrap(), play(&b, mv)));
        }
    }
    let mut out = BufWriter::new(fs::File::create(p.join("links.jsonl"))?);
    for (i, j, b) in data {
        let ks = b
            .legal_moves()
            .into_iter()
            .filter_map(|m| ids.get(&key(&play(&b, m))).copied())
            .collect::<Vec<_>>();
        serde_json::to_writer(&mut out, &(i, j, ks))?;
        writeln!(out)?;
    }
    out.flush()?;
    Ok(())
}
