"""Settlement evidence for historical ledgers only. Never feed these rows to selection.

The dividend feed supplies the record date and ex-date, but omits the payment
date. Bind issuer payment notices to their exact archived events instead of
assuming that an ex-date implies a cash flow. Rates are gross RMB per share.
"""
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import json

from sqlalchemy import bindparam, text


@dataclass(frozen=True)
class _Notice:
    code: str
    period: str
    record_date: str
    ex_date: str
    pay_date: str
    gross: str
    article: str
    url: str
    reference_adjustment: str | None = None
    title: str | None = None


# The last amount, where different, is the exchange price adjustment. An
# ordinary investor receives the declared cash rate, not the diluted rate.
_PAYMENTS = {
    "d8f99409ad3e23734a6b6237e13b6fe73673023196a95463d55675a3bf2a63d9": _Notice(
        "000969", "2025-12-31", "2026-06-17", "2026-06-18", "2026-06-18", "0.20",
        "AN202606111823459227",
        "https://disc.static.szse.cn/download/disc/disk03/finalpage/2026-06-12/9647f827-ca39-42e8-8524-ca4246726db1.PDF#page=2",
        title="安泰科技:安泰科技股份有限公司2025年权益分派实施公告"),
    "56fce92c04f5ffd1893a9059655585777ea76e7fc0268f1380a7c8073f8285b0": _Notice(
        "600887", "2025-09-30", "2025-12-16", "2025-12-17", "2025-12-17", "0.48",
        "AN202512081796416438", "https://static.cninfo.com.cn/finalpage/2025-12-09/1224859455.PDF#page=1",
        title="伊利股份:内蒙古伊利实业集团股份有限公司2025年中期权益分派实施公告"),
    "01f747231e6a8ebd334cd49494f626cb66686902689e4302ff4b4c2b07297f03": _Notice(
        "601398", "2025-12-31", "2026-05-12", "2026-05-13", "2026-05-13", "0.1689",
        "AN202605061821991182", "https://static.cninfo.com.cn/finalpage/2026-05-07/1225279750.PDF#page=1",
        title="工商银行:工商银行A股2025年年度分红派息实施公告"),
    "086fa7b0007a73d065ba540400892e553102b95423d540454d1f2eb4aa31234c": _Notice(
        "301092", "2025-12-31", "2026-06-22", "2026-06-23", "2026-06-23", "0.26",
        "AN202606121823512883", "https://static.cninfo.com.cn/finalpage/2026-06-12/1225367780.PDF",
        "0.2591728"),
    "51733c9ca653945499d139cc9b7faa2f85d9ecafea677569fd85422c41f88b1b": _Notice(
        "000811", "2025-12-31", "2026-06-24", "2026-06-25", "2026-06-25", "0.10",
        "AN202606161823603639", "https://static.cninfo.com.cn/finalpage/2026-06-17/1225373097.PDF#page=1"),
    "f475317b9d2d555bf958af51c75adf47bbb7a13a81dc56f8a80f6b63e4a924fb": _Notice(
        "600900", "2025-12-31", "2026-07-16", "2026-07-17", "2026-07-17", "0.79",
        "AN202607091826845795", "https://static.cninfo.com.cn/finalpage/2026-07-10/1225416894.PDF#page=1"),
    "24b49b0a0485375eefbd66e4a2a8feedcd8da976c28dc6180f7159d3cf0b4adc": _Notice(
        "002823", "2025-12-31", "2026-05-15", "2026-05-18", "2026-05-18", "0.244276",
        "AN202605111822166270",
        "https://disc.static.szse.cn/download/disc/disk03/finalpage/2026-05-12/c27810b8-6812-49f0-b53f-71934a21520e.PDF#page=2",
        "0.2436283"),
    "449c7c4572d327ae2370ca20f1bcaf8d25d214920b8b9d9a3b6ed7a9c231b56b": _Notice(
        "601636", "2025-12-31", "2026-06-09", "2026-06-10", "2026-06-10", "0.11",
        "AN202606021823163681",
        "https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12369398&stockid=601636"),
    "64f94f04487a370bf03ab47cab510b8871fb21b1d766b06929cea1ffea70deb8": _Notice(
        "300219", "2025-12-31", "2026-06-17", "2026-06-18", "2026-06-18", "0.10",
        "AN202606111823457878", "https://cfi.cn/p20260611001359.html"),
    "9627f89f015e943a761e3f3a6bc17c82a8f5f77c81e2e85209dac8b0469c206e": _Notice(
        "601198", "2025-12-31", "2026-07-27", "2026-07-28", "2026-07-28", "0.09",
        "AN202607191827109093", "https://stock.stockstar.com/notice/SN2026071900004343.shtml"),
    "b14e179297140fc536fae4ca76d63ccdbd9848ade67dc6cc8e3e223d9d1ed6ae": _Notice(
        "600674", "2025-12-31", "2026-07-30", "2026-07-31", "2026-07-31", "0.50",
        "AN202607231827287879", "https://static.cninfo.com.cn/finalpage/2026-07-24/1225438315.PDF#page=1"),
    "9af9558a51cbcbe886a81c5fd448277b505a158e9fa99f562a045b6f347c264b": _Notice(
        "000429", "2025-12-31", "2026-08-07", "2026-08-10", "2026-08-10", "0.604",
        "AN202607301827490827", "https://static.cninfo.com.cn/finalpage/2026-07-31/1225448017.PDF"),
    "2b7cbfabda13e26257c5c1f184ce827728f47858911bc42454c8d0d2f1aef772": _Notice(
        "601318", "2026-06-30", "2026-09-09", "2026-09-10", "2026-09-10", "0.98",
        "AN202609021828924181",
        "https://www1.hkexnews.hk/listedco/listconews/sehk/2026/0902/2026090201633_c.pdf#page=2"),
    "b947325f93fd6b73f602ab740ef260e5b6645236725213440601cd9753358e88": _Notice(
        "002154", "2025-12-31", "2026-05-28", "2026-05-29", "2026-05-29", "0.17",
        "AN202605201822499083", "https://disc.static.szse.cn/disc/disk03/finalpage/2026-05-21/dfa48b53-a83e-4e0d-baab-bc61df32bd98.PDF#page=2"),
    "598f05f0b9f033266b6dbd1643877639c5a6d817d9351e786dc5b925080317bd": _Notice(
        "002892", "2025-12-31", "2026-05-29", "2026-06-01", "2026-06-01", "0.022",
        "AN202605221822684793", "https://static.cninfo.com.cn/finalpage/2026-05-23/1225325003.PDF#page=2",
        "0.0219750"),
    "5cbca65378b1dd13c2aa0615fe78a93770731bd1d64da0c179eee36142cd97b6": _Notice(
        "600941", "2025-12-31", "2026-06-04", "2026-06-05", "2026-06-05", "2.2012",
        "AN202605281822951440", "https://static.cninfo.com.cn/finalpage/2026-05-29/1225336294.PDF#page=1",
        title="中国移动:2025年末期利润分派A股实施公告"),
    "7fe1d4edcb835055487c7ae60f064aaf09702f0cce236f9a8ee0149a1000bcc1": _Notice(
        "603823", "2025-12-31", "2026-06-04", "2026-06-05", "2026-06-05", "0.13",
        "AN202605291823029890", "https://static.cninfo.com.cn/finalpage/2026-05-30/1225340285.PDF#page=1"),
    "644cda78f74aff12da1e600a4b47629988f1b8eecbe286f05b24061de4346886": _Notice(
        "601702", "2025-12-31", "2026-06-05", "2026-06-08", "2026-06-08", "0.30",
        "AN202605281822947139", "https://static.cninfo.com.cn/finalpage/2026-05-29/1225335324.PDF#page=1"),
    "b0067ffc8784b0a8bf88a209485bd40b2784ab41baf7ee9dd65795c9cfd1a00e": _Notice(
        "601101", "2025-12-31", "2026-06-10", "2026-06-11", "2026-06-11", "0.25",
        "AN202606041823249863", "https://stock.stockstar.com/notice/SN2026060400031846.shtml"),
    "6cfbc5ed154216dd40c6c0bae4e4cc3be09d857214fdc26986a3aab601243904": _Notice(
        "000920", "2025-12-31", "2026-06-15", "2026-06-16", "2026-06-16", "0.164",
        "AN202606081823365394", "https://static.cninfo.com.cn/finalpage/2026-06-09/1225358444.PDF#page=2",
        title="沃顿科技:2025年年度分红派息实施公告"),
    "4c6a8d778346051ebb4515cd42fc2155516905da35cfddf769ff53db62df0b6a": _Notice(
        "600008", "2025-12-31", "2026-06-17", "2026-06-18", "2026-06-18", "0.08",
        "AN202606101823422061", "https://static.cninfo.com.cn/finalpage/2026-06-11/1225362036.PDF#page=1"),
    "5208ccdfe6170d5726b4749ad2141ae73617bb1fe4339c197706ca01fa64f45c": _Notice(
        "600919", "2025-12-31", "2026-07-09", "2026-07-10", "2026-07-10", "0.2332",
        "AN202607031826699359", "https://static.cninfo.com.cn/finalpage/2026-07-04/1225409009.PDF#page=1"),
    "a6babc6650b1bb90dff3a942cea3a51f72e1e34f4a756da112f3379e08dd3e7e": _Notice(
        "603068", "2025-12-31", "2026-07-09", "2026-07-10", "2026-07-10", "0.01",
        "AN202607011826632826", "https://vip.stock.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12425841&stockid=603068"),
    "ea0ea81b4d03e9a133984ded9ae8a6cb4a279a6e0695b646e214d39db72b5b3f": _Notice(
        "601838", "2025-12-31", "2026-07-10", "2026-07-13", "2026-07-13", "0.921",
        "AN202607061826749681", "https://static.cninfo.com.cn/finalpage/2026-07-07/1225411908.PDF#page=1"),
    "0403576d0a92e23b827e4a189bb81d88ff94ef8ccccc25a2205fc54b7130911a": _Notice(
        "600369", "2025-12-31", "2026-07-16", "2026-07-17", "2026-07-17", "0.076",
        "AN202607091826844724", "https://wap.stockstar.com/detail/SN2026070900029526"),
    "b5cc84d3bc562dc728e3cc8f7f3f41f9ee3bcbbf929c4e806906500bd89a462a": _Notice(
        "600015", "2025-12-31", "2026-07-29", "2026-07-30", "2026-07-30", "0.32",
        "AN202607221827260039", "https://static.cninfo.com.cn/finalpage/2026-07-23/1225437411.PDF#page=1"),
    "1dec21b56b9af5361a4cafc72fb66db3ca6852612d072a3ab4f8d858b934b5d7": _Notice(
        "601377", "2025-12-31", "2026-07-30", "2026-07-31", "2026-07-31", "0.10",
        "AN202607241827325154", "https://static.cninfo.com.cn/finalpage/2026-07-25/1225441740.PDF#page=1"),
    "894df3497ae827256d875f67801c58d8cb32836d3922125861bf0f1125b06950": _Notice(
        "600746", "2025-12-31", "2026-08-18", "2026-08-19", "2026-08-19", "0.04",
        "AN202608121827905421", "https://stock.stockstar.com/notice/SN2026081200032635.shtml"),
    "190c30a0c0c715b1a93a9d9a1bdc3db38e902d24d062efee6a0087f1f05af7c2": _Notice(
        "000001", "2026-06-30", "2026-09-23", "2026-09-24", "2026-09-24", "0.249",
        "AN202609161829468183", "https://epaper.cs.com.cn/zgzqb/wap/html/2026-09/17/nw.D110000zgzqb_20260917_5-A16.htm"),
    "15c80ca8191982d632070d6add4d431444980c0cc2671759c8604d77105fc6d6": _Notice(
        "002275", "2026-09-30", "2026-11-10", "2026-11-11", "2026-11-11", "0.15",
        "AN202611041831415951", "https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12691916&stockid=002275",
        title="桂林三金:2026年前三季度分红派息实施公告"),
    "f8ca0da3fe315414ff89869f634c09a4056751af71a270bfa50a2d5e0d51c0b9": _Notice(
        "600377", "2026-06-30", "2026-12-04", "2026-12-07", "2026-12-07", "0.25",
        "AN202611301832215882", "https://static.cninfo.com.cn/finalpage/2026-12-01/1225696521.PDF#page=1"),
    "ea56d2a9688f20353b81a8d97dfa9b3a149e6189b6e90b4f7ea7a5f4182f6509": _Notice(
        "300057", "2025-12-31", "2026-05-25", "2026-05-26", "2026-05-26", "0.01",
        "AN202605191822453301", "https://static.cninfo.com.cn/finalpage/2026-05-20/1225317781.PDF",
        title="万顺新材:2025年度分红派息实施公告"),
    "27598745b58d848321885b5eb484139fd490be1f8a02be6a55efbe762a8e9fcf": _Notice(
        "300088", "2025-12-31", "2026-06-02", "2026-06-03", "2026-06-03", "0.05",
        "AN202605261822885645", "https://static.cninfo.com.cn/finalpage/2026-05-27/1225331444.PDF#page=1",
        "0.0495845", title="长信科技:2025年度利润分配实施公告"),
    "81aa04014a7330df7a7ac0bca7aee44c0ed59b9a0bb0916a7cd7dd5615443e93": _Notice(
        "600562", "2025-12-31", "2026-07-08", "2026-07-09", "2026-07-09", "0.152",
        "AN202607021826661687", "https://static.cninfo.com.cn/finalpage/2026-07-03/1225405779.PDF#page=1"),
    "18fb375cbbe9366a53e02ceca3988fb0349a095714c57e81310dc402a1a9874a": _Notice(
        "600739", "2025-12-31", "2026-08-12", "2026-08-13", "2026-08-13", "0.15",
        "AN202608061827717250", "https://static.cninfo.com.cn/finalpage/2026-08-07/1225462191.PDF#page=1"),
    "d08690fc88fd7468023c16ab9e7e3d713c04fc57619323721d3183128cc27333": _Notice(
        "603687", "2025-12-31", "2026-06-18", "2026-06-22", "2026-06-22", "0.04244",
        "AN202606111823460717",
        "https://big5.sse.com.cn/site/cht/www.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-06-12/603687_20260612_RX4Y.pdf#page=1",
        "0.04"),
    "ae3588a3a5c8608425829f420e30934546c7385ae7f001e434398be0fc1e2d08": _Notice(
        "600763", "2026-09-30", "2026-11-24", "2026-11-25", "2026-11-25", "0.45",
        "AN202611181831830202", "https://static.cninfo.com.cn/finalpage/2026-11-19/1225677691.PDF"),
    "aa08b83512355334e26815a227b4aa01d8af089c0337aad5674fa9d4bf11a9b2": _Notice(
        "601009", "2026-06-30", "2026-11-24", "2026-11-25", "2026-11-25", "0.33122",
        "AN202611171831790734",
        "https://big5.sse.com.cn/site/cht/www.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-11-18/601009_20261118_U511.pdf#page=1"),
    "781d85c80a5efe9ebb0adb70ccba5c199a2a0c52a6e3bb8972755c88499b2c45": _Notice(
        "002119", "2025-12-31", "2026-05-07", "2026-05-08", "2026-05-08", "0.04",
        "AN202604271821612459", "https://static.cninfo.com.cn/finalpage/2026-04-28/1225200200.PDF#page=2",
        title="康强电子:2025年年度权益分派实施公告"),
    "47e8ae0276881214045a976339f930eefb67aaeab4154beb2458d0314d38cc91": _Notice(
        "301081", "2025-12-31", "2026-06-05", "2026-06-08", "2026-06-08", "0.05",
        "AN202606011823132833", "https://static.cninfo.com.cn/finalpage/2026-06-01/1225343896.PDF#page=3",
        title="严牌股份:2025年年度权益分派实施公告"),
    "f52b6d2db0e666a98cf56a856b1077a26763bc80443e1cae1cac9a9464d11b59": _Notice(
        "601998", "2025-12-31", "2026-06-09", "2026-06-10", "2026-06-10", "0.193",
        "AN202606021823164068", "https://static.cninfo.com.cn/finalpage/2026-06-03/1225346513.PDF#page=1",
        title="中信银行:中信银行股份有限公司2025年年度A股普通股分红派息实施公告"),
    "2aae71525f79f9ac2e2add9c77d37f2fcbd295a09b9e4ffb10d8e65ecaadaf72": _Notice(
        "002057", "2025-12-31", "2026-06-22", "2026-06-23", "2026-06-23", "0.058",
        "AN202606111823456541", "https://static.cninfo.com.cn/finalpage/2026-06-12/1225364815.PDF#page=2",
        title="中钢天源:2025年度分红派息实施公告"),
    "19bd6ce6cb5c4076e66a7edfa25b7edb696c1d0e5bd2149be7adc1e3ac4e5bbe": _Notice(
        "300488", "2025-12-31", "2026-06-29", "2026-06-30", "2026-06-30", "0.20",
        "AN202606231823778595", "https://static.cninfo.com.cn/finalpage/2026-06-23/1225384361.PDF#page=2",
        reference_adjustment="0.1968622",
        title="恒锋工具:2025年年度权益分派实施公告"),
    "50cde5cf477fb5ac382aae4c08124db2c564236c5c55747f942485851e4f0087": _Notice(
        "300041", "2025-12-31", "2026-06-29", "2026-06-30", "2026-06-30", "0.15",
        "AN202606231823771919", "https://static.cninfo.com.cn/finalpage/2026-06-23/1225382719.PDF#page=2",
        title="回天新材:2025年年度权益分派实施公告"),
    "32d16ce62c0828c515dc9a8b4e3d871a9e2eb8a94f5e188fd5c9041313092ae3": _Notice(
        "601988", "2025-12-31", "2026-07-09", "2026-07-10", "2026-07-10", "0.1169",
        "AN202607051826728109", "https://static.cninfo.com.cn/finalpage/2026-07-06/1225410311.PDF#page=1",
        title="中国银行:中国银行股份有限公司2025年年度A股分红派息实施公告"),
    "6d7d5199676fad25e513ac78d663adfb9b738373ca757fed6a7641b62e3a937e": _Notice(
        "603099", "2025-12-31", "2026-07-09", "2026-07-10", "2026-07-10", "0.145",
        "AN202607021826665486", "https://static.cninfo.com.cn/finalpage/2026-07-03/1225406891.PDF#page=1",
        title="长白山:长白山旅游股份有限公司2025年年度权益分派实施公告"),
    "a3870b3b0153815f2e3d3f330d0e6d638efc48f800cd94afe0fc62048299e41b": _Notice(
        "601375", "2025-12-31", "2026-08-13", "2026-08-14", "2026-08-14", "0.022",
        "AN202608051827670048", "https://static.cninfo.com.cn/finalpage/2026-08-06/1225459099.PDF#page=1",
        title="中原证券:中原证券股份有限公司2025年年度权益分派实施公告"),
    "881add12af40b598d23ae8551324b5b7f17661b3149a4ae2406cedee0b8c85fe": _Notice(
        "301381", "2026-06-30", "2026-09-09", "2026-09-10", "2026-09-10", "0.25",
        "AN202609021828931291", "https://static.cninfo.com.cn/finalpage/2026-09-02/1225544574.PDF#page=2",
        title="赛维时代:2026年半年度权益分派实施公告"),
    "5fe2f53705652b894a3449a60c93faa0f1bbe950eb5c74cbd2e56820f81566ec": _Notice(
        "600233", "2026-06-30", "2026-09-15", "2026-09-16", "2026-09-16", "0.12",
        "AN202609091829172494", "https://static.cninfo.com.cn/finalpage/2026-09-10/1225555118.PDF#page=3",
        title="圆通速递:圆通速递股份有限公司2026年中期利润分配实施公告"),
    "d95acbe88300b3a8333681963311ec4acf059c982aa3fefb1ce2359d7dfbfae2": _Notice(
        "600926", "2026-06-30", "2026-09-24", "2026-09-28", "2026-09-28", "0.46",
        "AN202609181829616200", "https://static.cninfo.com.cn/finalpage/2026-09-19/1225571370.PDF#page=1",
        title="杭州银行:杭州银行2026年半年度权益分派实施公告"),
    "c3671a822e103103846eaccc94f1a24b8d5c2a40f4b75ee813f238f7749c335b": _Notice(
        "000739", "2026-06-30", "2026-09-30", "2026-10-08", "2026-10-08", "0.139",
        "AN202609231829814037", "https://static.cninfo.com.cn/finalpage/2026-09-24/1225580362.PDF#page=2",
        reference_adjustment="0.1348349",
        title="普洛药业:2026年中期分红派息实施公告"),
    "b294063ed672a4051ace12185a294704d782558a6563fc14c6e4cbe02eb0df2b": _Notice(
        "002142", "2026-06-30", "2026-11-04", "2026-11-05", "2026-11-05", "0.40",
        "AN202610291831173654", "https://static.cninfo.com.cn/finalpage/2026-10-30/1225640436.PDF#page=3",
        title="宁波银行:宁波银行股份有限公司2026年半年度权益分派实施公告"),
    "80e3a7ee2eae75dfcfe871e3a3b542a57afe30abac1e085485786d0108c3fe89": _Notice(
        "601328", "2026-06-30", "2026-12-10", "2026-12-11", "2026-12-11", "0.168",
        "AN202612061832423474", "https://static.cninfo.com.cn/finalpage/2026-12-07/1225710431.PDF#page=1",
        title="交通银行:交通银行2026年半年度A股分红派息实施公告"),
    "d509f189b6eeb1a2ca4a8370beea3d90e6c4aaa6cb56f8a32eded866f6534909": _Notice(
        "601658", "2026-06-30", "2026-12-10", "2026-12-11", "2026-12-11", "0.133",
        "AN202612031832346201", "https://static.cninfo.com.cn/finalpage/2026-12-04/1225706670.PDF#page=1",
        title="邮储银行:中国邮政储蓄银行股份有限公司2026年半年度权益分派实施公告"),
    "14474b1d1252dea578d58436c3869d707437aeb9850ee6b6e2de8861289e451f": _Notice(
        "600177", "2025-09-30", "2026-03-26", "2026-03-27", "2026-03-27", "0.08",
        "AN202603201820672386", "https://static.cninfo.com.cn/finalpage/2026-03-21/1225021965.PDF#page=2",
        reference_adjustment="0.0779",
        title="雅戈尔:雅戈尔时尚股份有限公司2025年第三季度权益分派实施公告"),
    "c90cb7646e491e5db60efd1d47f888e89fa237ef1f1abe48177cd22d72cde6d7": _Notice(
        "600398", "2025-12-31", "2026-05-08", "2026-05-11", "2026-05-11", "0.41",
        "AN202604291821765172", "https://static.cninfo.com.cn/finalpage/2026-04-30/1225262692.PDF#page=1",
        title="海澜之家:海澜之家集团股份有限公司2025年年度权益分派实施公告"),
    "57a97634e73e853ea854a91762f1579564ff5bd1f4fe80bcfb19beb4f253aca8": _Notice(
        "600845", "2025-12-31", "2026-05-14", "2026-05-15", "2026-05-15", "0.23",
        "AN202605071822035375", "https://static.cninfo.com.cn/finalpage/2026-05-08/1225282719.PDF#page=1",
        title="宝信软件:2025年年度权益分派实施公告"),
    "f92572889c9a384b911f23cdcd7830733337fecae36f53455409b3fd2ee2f423": _Notice(
        "300739", "2025-12-31", "2026-06-05", "2026-06-08", "2026-06-08", "0.07",
        "AN202606011823132817", "https://static.cninfo.com.cn/finalpage/2026-06-01/1225343897.PDF#page=2",
        title="明阳电路:2025年度权益分派实施公告"),
    "a727c9e5578bff49430544868ba6785edb547990e23328eb9b15e6790decaa2d": _Notice(
        "601166", "2025-12-31", "2026-06-11", "2026-06-12", "2026-06-12", "0.501",
        "AN202606071823340949", "https://static.cninfo.com.cn/finalpage/2026-06-08/1225356324.PDF#page=1",
        title="兴业银行:兴业银行2025年年度A股权益分派实施公告"),
    "51735d03856527fe0bd67df92e0cd44e970a810585f1854ba44916fd6eed5cda": _Notice(
        "601916", "2025-12-31", "2026-06-25", "2026-06-26", "2026-06-26", "0.131",
        "AN202606181823669690", "https://static.cninfo.com.cn/finalpage/2026-06-19/1225378565.PDF#page=1",
        title="浙商银行:浙商银行股份有限公司2025年度A股权益分派实施公告"),
    "8341553739dea41183aa993637a725886b1f63b45c7dcdfbbe44712c5f5224b8": _Notice(
        "601108", "2025-12-31", "2026-07-03", "2026-07-06", "2026-07-06", "0.05",
        "AN202606261824982614", "https://static.cninfo.com.cn/finalpage/2026-06-27/1225393275.PDF#page=2",
        title="财通证券:2025年年度权益分派实施公告(修订版)"),
    "9966d9406ab33a8c7cc3c939b94c045355d28629e65d1a91cbc1aed09242fd08": _Notice(
        "000750", "2025-12-31", "2026-07-09", "2026-07-10", "2026-07-10", "0.03",
        "AN202607031826704941", "https://static.cninfo.com.cn/finalpage/2026-07-04/1225409996.PDF#page=3",
        title="国海证券:国海证券股份有限公司2025年年度权益分派实施公告"),
    "66cbe3a1cbd643533d40d53b14dbb446a9bd90a0c4fa0fdd20c69b307c6bb8aa": _Notice(
        "601156", "2025-12-31", "2026-07-15", "2026-07-16", "2026-07-16", "0.677",
        "AN202607071826774102", "https://static.cninfo.com.cn/finalpage/2026-07-08/1225413408.PDF#page=1",
        title="东航物流:东航物流2025年年度权益分派实施公告"),
    "e29c3d4e589f6e86c7e7cf13b23f4719740079b0359e8458a1489f9d57263f70": _Notice(
        "601186", "2025-12-31", "2026-07-27", "2026-07-28", "2026-07-28", "0.30",
        "AN202607191827109091", "https://static.cninfo.com.cn/finalpage/2026-07-20/1225431400.PDF#page=1",
        title="中国铁建:中国铁建2025年年度权益分派实施公告"),
    "000a830d11134d08df50c01e2eb6a9dc5419097c415d7f0178f884c426f320c0": _Notice(
        "601555", "2025-12-31", "2026-08-06", "2026-08-07", "2026-08-07", "0.22",
        "AN202607311827531090", "https://static.cninfo.com.cn/finalpage/2026-08-01/1225451173.PDF#page=1",
        title="东吴证券:东吴证券股份有限公司2025年年度权益分派实施公告"),
    "b264fe0accbb30e67071b4747e109d7a0dcf31b1759dca5cf28ef693e56a7c40": _Notice(
        "600177", "2026-06-30", "2026-09-17", "2026-09-18", "2026-09-18", "0.20",
        "AN202609111829275880", "https://static.cninfo.com.cn/finalpage/2026-09-12/1225560798.PDF#page=2",
        title="雅戈尔:雅戈尔时尚股份有限公司2026年半年度权益分派实施公告"),
    "d2390d2e428600bef56a13c31effbe1dfffbab9561bfe34ac9368b10d5062e5b": _Notice(
        "600312", "2026-06-30", "2026-10-14", "2026-10-15", "2026-10-15", "0.242",
        "AN202610081830212364", "https://static.cninfo.com.cn/finalpage/2026-10-09/1225597190.PDF#page=1",
        title="平高电气:河南平高电气股份有限公司2026年半年度权益分派实施公告"),
    "8c1ab5fe9978a8eab274bd853e4da61afba55e07e1b182167e6e9fb1977208da": _Notice(
        "601128", "2026-06-30", "2026-11-12", "2026-11-13", "2026-11-13", "0.13",
        "AN202611081831532375", "https://static.cninfo.com.cn/finalpage/2026-11-09/1225662739.PDF#page=1",
        title="常熟银行:江苏常熟农村商业银行股份有限公司2026年半年度权益分派实施公告"),
}


def _verified(row, notice, proof):
    source = row["source_payload_json"]
    if not source or not notice or not row["first_received_at"] or not row["received_at"]:
        return None
    digest = hashlib.sha256(source.encode("utf-8")).hexdigest()
    if digest != row["data_version"] or digest != row["source_hash"]:
        return None
    try:
        event = json.loads(source, parse_float=Decimal)
        gross = Decimal(str(event["PRETAX_BONUS_RMB"])) / 10
        if (not gross.is_finite() or gross != Decimal(proof.gross) or gross <= 0
                or any(event[k] not in (None, 0) for k in ("BONUS_RATIO", "IT_RATIO", "BONUS_IT_RATIO"))):
            return None
    except (KeyError, TypeError, InvalidOperation, ValueError):
        return None
    code = proof.code
    symbol = code + (".SH" if code.startswith("6") else ".SZ")
    disclosed = str(notice["display_time"])
    if not (
        row["stock_code"] == event.get("SECURITY_CODE") == notice["stock_code"] == code
        and event.get("SECUCODE") == symbol
        and str(row["report_period"]) == str(event.get("REPORT_DATE"))[:10] == proof.period
        and str(row["ex_dividend_date"]) == str(event.get("EX_DIVIDEND_DATE"))[:10] == proof.ex_date == proof.pay_date
        and str(event.get("EQUITY_RECORD_DATE"))[:10] == proof.record_date < proof.ex_date
        and row["assign_progress"] == event.get("ASSIGN_PROGRESS") == "实施分配"
        and row["dividend_plan"] == event.get("IMPL_PLAN_PROFILE")
        and row["dividend_plan"] and not any(word in row["dividend_plan"] for word in ("送", "转", "股配"))
        and row["data_source"] == "eastmoney_stock_dividend" and row["quality_status"] == "COMPLETE"
        and notice["art_code"] == proof.article and notice["title"]
        and (notice["title"] == proof.title if proof.title else "权益分派实施公告" in notice["title"])
        and str(event.get("NOTICE_DATE"))[:10] == str(notice["notice_date"]) <= proof.record_date
        and disclosed[:10].startswith("20") and disclosed[:10] <= proof.record_date
        and notice["received_at"] and notice["association_validated"] == 1
        and notice["quality_status"] == "SOURCE_IDENTITY_VALIDATED" and notice["permission_status"] == "PUBLIC"
    ):
        return None
    return dict(code=code, event_id=row["event_id"], ex_date=proof.ex_date, record_date=proof.record_date,
                pay_date=proof.pay_date, gross_per_share=float(gross),
                reference_adjustment=float(proof.reference_adjustment or proof.gross),
                source=row["data_source"], source_hash=digest, source_batch=row["batch_id"],
                revision_first_received_at=str(row["first_received_at"]), received_at=str(row["received_at"]),
                notice_id=proof.article, notice_url=proof.url, notice_title=notice["title"],
                disclosed_at=disclosed, notice_received_at=str(notice["received_at"]),
                scope="RETROSPECTIVE_SETTLEMENT_ONLY")


def load_actions(engine, start, end):
    """Return only verified single-event, cash-only payments in the inclusive interval."""
    if date.fromisoformat(start) > date.fromisoformat(end):
        raise ValueError("invalid corporate action date range")
    relevant = {k:v for k,v in _PAYMENTS.items() if start <= v.ex_date <= end}
    if not relevant:
        return []
    codes = sorted({v.code for v in relevant.values()})
    with engine.connect() as conn:
        # Fetch all events for those instruments so same-day conflicts cannot
        # disappear through a premature filter by article or payment amount.
        rows = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ d.stock_code,d.ex_dividend_date,d.event_id,
                d.report_period,d.dividend_plan,d.assign_progress,d.data_source,d.quality_status,
                d.source_payload_json,d.received_at,d.batch_id,d.data_version,r.source_hash,r.first_received_at
            FROM sm_dividend d LEFT JOIN sm_dividend_source_revision r
                ON r.event_id=d.event_id AND r.source_hash=d.data_version
            WHERE d.stock_code IN :codes AND d.ex_dividend_date BETWEEN :start AND :end
            ORDER BY d.ex_dividend_date,d.stock_code
        """).bindparams(bindparam("codes", expanding=True)), dict(codes=codes, start=start, end=end)).mappings().all()
        notices = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code,art_code,title,notice_date,display_time,
                association_validated,quality_status,permission_status,received_at
            FROM si_notice_eastmoney WHERE stock_code IN :codes AND art_code IN :ids
                AND data_source='eastmoney_notice' AND notice_date <= :end
        """).bindparams(bindparam("codes", expanding=True), bindparam("ids", expanding=True)),
            dict(codes=codes, ids=[v.article for v in relevant.values()], end=end)).mappings().all()
    counts = Counter((r["stock_code"], r["ex_dividend_date"]) for r in rows)
    events = Counter(r["event_id"] for r in rows)
    articles = Counter(n["art_code"] for n in notices)
    indexed = {n["art_code"]: n for n in notices if articles[n["art_code"]] == 1}
    result = []
    for row in rows:
        proof = relevant.get(row["event_id"])
        if not proof or events[row["event_id"]] != 1 or counts[row["stock_code"], row["ex_dividend_date"]] != 1:
            continue
        action = _verified(row, indexed.get(proof.article), proof)
        if action:
            result.append(action)
    return result
