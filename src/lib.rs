//! 轻取下载核心。各下载协议由独立引擎实现。

pub mod http;

mod ffi;
mod logging;
mod manager;
mod service;
mod task;
mod torrent;
