import discord
from discord import app_commands, ui
import requests
import json
import os
import threading
import asyncio
import sqlite3
from flask import Flask, request

# ============================================================
# DATABASE
# ============================================================

DB_PATH = "/data/tmm.db"
if not os.path.exists("/data"):
    os.makedirs("data", exist_ok=True)
    DB_PATH = "data/tmm.db"

def db_connect():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def db_init():
    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                channel_id      INTEGER PRIMARY KEY,
                amount          TEXT NOT NULL,
                currency        TEXT DEFAULT 'LTC',
                network         TEXT DEFAULT 'Litecoin',
                buyer_id        INTEGER,
                seller_id       INTEGER,
                status          TEXT DEFAULT 'awaiting_release',
                created_at      INTEGER DEFAULT (strftime('%s','now')),
                updated_at      INTEGER DEFAULT (strftime('%s','now'))
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS payout_log (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id      INTEGER,
                track_id        TEXT,
                address         TEXT,
                amount          TEXT,
                currency        TEXT,
                status          TEXT,
                created_at      INTEGER DEFAULT (strftime('%s','now'))
            )
        """)
        conn.commit()
    print(f"✅ Database initialised at {DB_PATH}")

def db_save_trade(channel_id: int, amount: str, currency: str = 'LTC', network: str = 'Litecoin', buyer_id: int = None, seller_id: int = None):
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO trades (channel_id, amount, currency, network, buyer_id, seller_id)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET
                amount     = excluded.amount,
                currency   = excluded.currency,
                network    = excluded.network,
                buyer_id   = COALESCE(excluded.buyer_id,  trades.buyer_id),
                seller_id  = COALESCE(excluded.seller_id, trades.seller_id),
                status     = 'awaiting_release',
                updated_at = strftime('%s','now')
        """, (channel_id, str(amount), currency, network, buyer_id, seller_id))
        conn.commit()

def db_get_trade(channel_id: int):
    with db_connect() as conn:
        row = conn.execute("SELECT * FROM trades WHERE channel_id = ?", (channel_id,)).fetchone()
        return dict(row) if row else None

def db_mark_released(channel_id: int):
    with db_connect() as conn:
        conn.execute(
            "UPDATE trades SET status = 'released', updated_at = strftime('%s','now') WHERE channel_id = ?",
            (channel_id,)
        )
        conn.commit()

def db_log_payout(channel_id: int, track_id: str, address: str, amount: str, currency: str, status: str):
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO payout_log (channel_id, track_id, address, amount, currency, status) VALUES (?,?,?,?,?,?)",
            (channel_id, track_id, address, amount, currency, status)
        )
        conn.commit()

# ============================================================
# CURRENCY CONFIG WITH CUSTOM EMOJIS
# ============================================================

CURRENCIES = {
    "LTC": {
        "name":        "Litecoin",
        "network":     "Litecoin",
        "emoji":       "<:ltc:1497271062008954910>",
        "symbol":      "LTC",
        "pay_currency":"LTC",
        "label":       "Request Litecoin",
        "fee":         "Deals $50+: $1 | Under $50: FREE",
    },
    "USDT_BEP20": {
        "name":        "USDT (BEP-20)",
        "network":     "BEP20",
        "emoji":       "<:usdtc:1497271116950011935>",
        "symbol":      "USDT",
        "pay_currency":"USDT",
        "label":       "Request USDT [BEP-20]",
        "fee":         "Deals $50+: $1 | Under $50: FREE",
    },
    "BTC": {
        "name":        "Bitcoin",
        "network":     "Bitcoin",
        "emoji":       "<:btc:1497270914218201270>",
        "symbol":      "BTC",
        "pay_currency":"BTC",
        "label":       "Request Bitcoin",
        "fee":         "Deals $50+: $1 | Under $50: FREE",
    },
    "ETH": {
        "name":        "Ethereum",
        "network":     "Ethereum",
        "emoji":       "<:ethirum:1497271006937485332>",
        "symbol":      "ETH",
        "pay_currency":"ETH",
        "label":       "Request Ethereum",
        "fee":         "Deals $50+: $1 | Under $50: FREE",
    },
    "USDT_TRC20": {
        "name":        "USDT (TRC20)",
        "network":     "TRC20",
        "emoji":       "<:usdtc:1497271116950011935>",
        "symbol":      "USDT",
        "pay_currency":"USDT",
        "label":       "Request USDT [TRC-20]",
        "fee":         "Deals $50+: $1 | Under $50: FREE",
    },
}

# ============================================================
# WEBHOOK SERVER
# ============================================================

app = Flask(__name__)

@app.route('/payment_webhook', methods=['POST'])
def payment_webhook():
    try:
        data = request.json
        if not data: return "no data", 400

        status         = str(data.get('status', '')).lower()
        channel_id_raw = data.get('description')
        usd_val        = data.get('amount', "0.00")

        txs     = data.get('txs', [])
        pay_val = "0.00"
        if txs:
            pay_val = txs[0].get('received_amount') or txs[0].get('sent_amount') or "0.00"
        else:
            pay_val = data.get('pay_amount') or data.get('value') or "0.00"

        if not channel_id_raw:
            return "ok", 200

        bot.loop.create_task(
            process_webhook_status(int(channel_id_raw), status, pay_val, usd_val)
        )
        return "ok", 200
    except Exception as e:
        print(f"WEBHOOK ERROR: {e}")
        return "error", 500

async def process_webhook_status(chan_id, status, pay_amount, usd_amount):
    try:
        channel = bot.get_channel(chan_id) or await bot.fetch_channel(chan_id)
        if not channel: return
        if status in ['paying', 'waiting', 'partially_paid']:
            await notify_detected(channel, pay_amount, usd_amount)
        elif status in ['paid', 'success', 'confirmed', 'completed']:
            await confirm_and_ask_release(channel, pay_amount)
    except Exception as e:
        print(f"DISCORD LOGIC ERROR: {e}")

async def notify_detected(channel, pay_amount, usd_amount):
    trade    = db_get_trade(channel.id)
    currency = trade['currency'] if trade else 'LTC'
    cfg      = CURRENCIES.get(currency, CURRENCIES['LTC'])
    embed    = discord.Embed(color=0xf1c40f)
    embed.set_author(name="• Transaction Detected")
    embed.add_field(name="Value (USD)",            value=f"`${usd_amount}`",                   inline=True)
    embed.add_field(name=f"Amount ({cfg['symbol']})", value=f"`{pay_amount} {cfg['symbol']}`", inline=True)
    embed.add_field(name="\u200b", value="Waiting for network confirmations...\n\n⚠️ **DO NOT DELIVER ITEMS YET.**", inline=False)
    await channel.send(embed=embed)

async def confirm_and_ask_release(channel, amount_paid):
    trade     = db_get_trade(channel.id)
    buyer_id  = trade['buyer_id']  if trade else None
    seller_id = trade['seller_id'] if trade else None
    currency  = trade['currency']  if trade else 'LTC'
    network   = trade['network']   if trade else 'Litecoin'
    cfg       = CURRENCIES.get(currency, CURRENCIES['LTC'])
    db_save_trade(channel.id, amount_paid, currency, network, buyer_id, seller_id)

    embed = discord.Embed(color=0x2ecc71)
    embed.set_author(name="• Funds Secured")
    embed.add_field(name="Amount",  value=f"`{amount_paid} {cfg['symbol']}`", inline=True)
    embed.add_field(name="Network", value=f"`{cfg['name']}`",                 inline=True)
    embed.add_field(
        name="\u200b",
        value="Funds are confirmed and locked in the TMM vault!\n\n**Seller:** Deliver items now.\n**Buyer:** Click 'Release' once you have verified the items.",
        inline=False
    )
    await channel.send(embed=embed, view=ReleaseAction(buyer_id=buyer_id, seller_id=seller_id))

# ============================================================
# PANEL — shown by /tmm_setup
# ============================================================

class TMM_Panel(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="Request Litecoin",     emoji="<:ltc:1497271062008954910>",  style=discord.ButtonStyle.secondary, custom_id="open_ltc",        row=0)
    async def open_ltc(self, interaction: discord.Interaction, button: ui.Button):
        await open_ticket(interaction, "LTC")

    @ui.button(label="Request USDT [BEP-20]", emoji="<:usdtc:1497271116950011935>", style=discord.ButtonStyle.secondary, custom_id="open_usdt_bep20", row=1)
    async def open_usdt_bep20(self, interaction: discord.Interaction, button: ui.Button):
        await open_ticket(interaction, "USDT_BEP20")

    @ui.button(label="Request Bitcoin",      emoji="<:btc:1497270914218201270>",    style=discord.ButtonStyle.secondary, custom_id="open_btc",        row=2)
    async def open_btc(self, interaction: discord.Interaction, button: ui.Button):
        await open_ticket(interaction, "BTC")

    @ui.button(label="Request Ethereum",     emoji="<:ethirum:1497271006937485332>", style=discord.ButtonStyle.secondary, custom_id="open_eth",        row=3)
    async def open_eth(self, interaction: discord.Interaction, button: ui.Button):
        await open_ticket(interaction, "ETH")

    @ui.button(label="Request USDT [TRC-20]", emoji="<:usdtc:1497271116950011935>",  style=discord.ButtonStyle.secondary, custom_id="open_usdt_trc20", row=4)
    async def open_usdt_trc20(self, interaction: discord.Interaction, button: ui.Button):
        await open_ticket(interaction, "USDT_TRC20")


async def open_ticket(interaction: discord.Interaction, currency: str):
    cfg = CURRENCIES[currency]
    overwrites = {
        interaction.guild.default_role: discord.PermissionOverwrite(read_messages=False),
        interaction.user:               discord.PermissionOverwrite(read_messages=True, send_messages=True),
    }
    chan = await interaction.guild.create_text_channel(
        f"tmm-{interaction.user.name}", overwrites=overwrites
    )
    await interaction.response.send_message(f"✅ Ticket opened: {chan.mention}", ephemeral=True)

    embed = discord.Embed(color=0x2b2d31)
    embed.set_author(name="• TMM | Secure Escrow")
    embed.description = (
        f"Welcome! This is a **{cfg['emoji']} {cfg['name']}** escrow ticket.\n\n"
        f"**Network:** `{cfg['network']}`\n"
        f"**Fee:** {cfg['fee']}\n\n"
        "**Step 1:** Paste your trade partner's **User ID** below."
    )
    await chan.send(embed=embed)

    def check(m): return m.author == interaction.user and m.channel == chan
    try:
        msg   = await bot.wait_for('message', check=check, timeout=120)
        other = await interaction.guild.fetch_member(int(msg.content.strip()))
        await chan.set_permissions(other, read_messages=True, send_messages=True)

        await chan.send(embed=discord.Embed(
            description=f"✅ {other.mention} added! Both of you select your roles.",
            color=0x2ecc71
        ))

        role_view = RoleSelect(interaction.user, other, currency)
        await role_view.send_initial(chan)

    except ValueError:
        await chan.send("❌ Invalid User ID. Please restart.")
    except discord.NotFound:
        await chan.send("❌ User not found in this server.")
    except asyncio.TimeoutError:
        await chan.send("⏰ Timed out. Please restart the ticket.")

# ============================================================
# ROLE SELECT (Clear naming: Buyer = pays, Seller = gets paid)
# ============================================================

def build_role_embed(currency: str, buyer=None, seller=None):
    cfg   = CURRENCIES.get(currency, CURRENCIES['LTC'])
    embed = discord.Embed(color=0x2b2d31)
    embed.set_author(name="• Select your role")
    embed.description = (
        f'• **"Buyer"** if you are **Sending** {cfg["emoji"]} {cfg["symbol"]} to the bot.\n'
        f'• **"Seller"** if you will be **Receiving** {cfg["emoji"]} {cfg["symbol"]} *later* from the bot.'
    )
    embed.add_field(name="Buyer (pays)",  value=buyer.mention  if buyer  else "—", inline=True)
    embed.add_field(name="Seller (gets paid)", value=seller.mention if seller else "—", inline=True)
    return embed


class RoleSelect(ui.View):
    def __init__(self, p1, p2, currency):
        super().__init__(timeout=None)
        self.buyer = None   # person who sends crypto
        self.seller = None  # person who receives crypto
        self.participants = [p1, p2]
        self.currency = currency

    async def send_initial(self, channel):
        await channel.send(embed=build_role_embed(self.currency), view=self)

    @ui.button(label="💰 Buyer (pays)", style=discord.ButtonStyle.primary)
    async def be_buyer(self, interaction: discord.Interaction, button: ui.Button):
        if interaction.user not in self.participants:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return
        if self.buyer:
            await interaction.response.send_message("❌ Buyer already selected.", ephemeral=True)
            return
        self.buyer = interaction.user
        await interaction.response.edit_message(embed=build_role_embed(self.currency, self.buyer, self.seller), view=self)
        await self.check_ready(interaction)

    @ui.button(label="💵 Seller (gets paid)", style=discord.ButtonStyle.primary)
    async def be_seller(self, interaction: discord.Interaction, button: ui.Button):
        if interaction.user not in self.participants:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return
        if self.seller:
            await interaction.response.send_message("❌ Seller already selected.", ephemeral=True)
            return
        self.seller = interaction.user
        await interaction.response.edit_message(embed=build_role_embed(self.currency, self.buyer, self.seller), view=self)
        await self.check_ready(interaction)

    @ui.button(label="Reset", style=discord.ButtonStyle.danger)
    async def reset_roles(self, interaction: discord.Interaction, button: ui.Button):
        if interaction.user not in self.participants:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return
        self.buyer = None
        self.seller = None
        await interaction.response.edit_message(embed=build_role_embed(self.currency), view=self)

    async def check_ready(self, interaction):
        if self.buyer and self.seller:
            cfg = CURRENCIES[self.currency]
            confirm_embed = discord.Embed(color=0x2b2d31)
            confirm_embed.set_author(name="• Is This Information Correct?")
            confirm_embed.add_field(name="Buyer (pays)",   value=self.buyer.mention,  inline=True)
            confirm_embed.add_field(name="Seller (gets paid)", value=self.seller.mention, inline=True)
            confirm_embed.add_field(name="Currency", value=f"{cfg['emoji']} {cfg['name']}", inline=False)
            confirm_embed.add_field(
                name="\u200b",
                value='Make sure you have selected the right role! If not, click "Incorrect".',
                inline=False
            )
            await interaction.channel.send(
                content=f"{self.buyer.mention} {self.seller.mention}",
                embed=confirm_embed,
                view=RoleConfirm(self.buyer, self.seller, self.currency)
            )


class RoleConfirm(ui.View):
    def __init__(self, buyer, seller, currency):
        super().__init__(timeout=None)
        self.buyer = buyer
        self.seller = seller
        self.currency = currency

    @ui.button(label="✔ Correct", style=discord.ButtonStyle.success)
    async def correct(self, interaction: discord.Interaction, button: ui.Button):
        if interaction.user not in [self.buyer, self.seller]:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(view=self)

        cfg = CURRENCIES[self.currency]
        await interaction.channel.send(embed=discord.Embed(
            description=f"🏁 {self.seller.mention}, please type the **USD price** for this trade:",
            color=0x9b59b6
        ))

        def check(m): return m.author == self.seller and m.channel == interaction.channel
        try:
            msg = await bot.wait_for('message', check=check, timeout=120)
            price_raw = msg.content.replace('$', '').strip()
            float(price_raw)

            fee = 1.0 if float(price_raw) >= 50 else 0.0
            total = round(float(price_raw) + fee, 2)

            terms_embed = discord.Embed(color=0x2b2d31)
            terms_embed.set_author(name="• Trade Terms")
            terms_embed.add_field(name="Buyer (pays)",    value=self.buyer.mention,  inline=True)
            terms_embed.add_field(name="Seller (gets paid)", value=self.seller.mention, inline=True)
            terms_embed.add_field(name="Currency", value=f"{cfg['emoji']} {cfg['name']}", inline=True)
            terms_embed.add_field(name="Price (USD)", value=f"`${price_raw}`", inline=True)
            terms_embed.add_field(name="Escrow Fee", value=f"`${fee:.2f}`", inline=True)
            terms_embed.add_field(name="Total Charged", value=f"`${total:.2f}`", inline=True)
            terms_embed.set_footer(text="Both parties must sign to generate the payment invoice.")
            await interaction.channel.send(
                embed=terms_embed,
                view=ConfirmDeal(self.buyer, self.seller, price_raw, self.currency)
            )
        except ValueError:
            await interaction.channel.send("❌ Invalid price. Please restart the ticket.")
        except asyncio.TimeoutError:
            await interaction.channel.send("⏰ Timed out waiting for price. Please restart.")

    @ui.button(label="✘ Incorrect", style=discord.ButtonStyle.danger)
    async def incorrect(self, interaction: discord.Interaction, button: ui.Button):
        if interaction.user not in [self.buyer, self.seller]:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(view=self)
        new_view = RoleSelect(self.buyer, self.seller, self.currency)
        await new_view.send_initial(interaction.channel)

# ============================================================
# CONFIRM DEAL (with anti-spam and lifetime fix)
# ============================================================

class ConfirmDeal(ui.View):
    def __init__(self, buyer, seller, price, currency):
        super().__init__(timeout=None)
        self.buyer = buyer
        self.seller = seller
        self.price = price
        self.currency = currency
        self.confirms = set()
        self.invoice_generated = False

    @ui.button(label="✍ Accept Terms & Sign", style=discord.ButtonStyle.success)
    async def confirm(self, interaction, button):
        if interaction.user not in [self.buyer, self.seller]:
            await interaction.response.send_message("❌ You are not part of this trade.", ephemeral=True)
            return

        # Prevent double-signing
        if interaction.user.id in self.confirms:
            await interaction.response.send_message("✅ You already signed!", ephemeral=True)
            return

        self.confirms.add(interaction.user.id)
        await interaction.response.send_message(f"✅ **{interaction.user.display_name}** signed.", ephemeral=False)

        # If both have signed, disable the button and create invoice
        if len(self.confirms) == 2 and not self.invoice_generated:
            self.invoice_generated = True
            for child in self.children:
                child.disabled = True
            await interaction.message.edit(view=self)   # gray out button
            await self.create_invoice(interaction)

    async def create_invoice(self, interaction):
        status_msg = await interaction.channel.send(
            embed=discord.Embed(description="⏳ Securing vault...", color=0x3498db)
        )
        try:
            cfg = CURRENCIES[self.currency]
            pay_cur = cfg['pay_currency']
            price = float(self.price)
            fee = 1.0 if price >= 50 else 0.0
            total = round(price + fee, 2)

            r = requests.post(
                'https://api.oxapay.com/v1/payment/white-label',
                json={
                    "amount": total,
                    "currency": "USD",
                    "pay_currency": pay_cur,
                    "description": str(interaction.channel_id),
                    "callback_url": "https://worker-production-4ae9.up.railway.app/payment_webhook",
                    "lifetime": 2880    # 2 days (Oxapay maximum)
                },
                headers={
                    'merchant_api_key': os.getenv("OXA_API_KEY"),
                    'Content-Type': 'application/json'
                },
                timeout=30
            )
            res = r.json()
            if res.get('status') == 200:
                data = res['data']
                db_save_trade(
                    channel_id=interaction.channel_id,
                    amount=data.get('pay_amount', '0'),
                    currency=self.currency,
                    network=cfg['network'],
                    buyer_id=self.buyer.id,
                    seller_id=self.seller.id
                )
                emb = discord.Embed(color=0x00ffcc)
                emb.set_author(name="• TMM | Secure Deposit")
                emb.add_field(name="Total (USD)", value=f"`${total:.2f}`", inline=True)
                emb.add_field(name="Currency", value=f"{cfg['emoji']} {cfg['name']}", inline=True)
                emb.add_field(name="Network", value=f"`{cfg['network']}`", inline=True)
                emb.add_field(name="Send Exactly", value=f"`{data.get('pay_amount')} {pay_cur}`", inline=True)
                emb.add_field(name="Deposit Address", value=f"`{data.get('address')}`", inline=False)
                emb.set_thumbnail(url=data.get('qr_code'))
                emb.set_footer(text="⚠️ Send EXACT amount shown. Do not send from an exchange.\n⏳ This invoice is valid for 2 days.")
                await status_msg.delete()
                await interaction.channel.send(embed=emb)
            else:
                err_msg = res.get('error', {}).get('message') or res.get('message', 'Unknown')
                await status_msg.edit(embed=discord.Embed(description=f"❌ Invoice error: {err_msg}", color=0xe74c3c))
        except Exception as e:
            await interaction.channel.send(f"❌ Error creating invoice: `{e}`")

# ============================================================
# RELEASE VIEW (Only Buyer can release, only Seller provides address)
# ============================================================

class ReleaseAction(ui.View):
    def __init__(self, buyer_id: int = None, seller_id: int = None):
        super().__init__(timeout=None)
        self.buyer_id = buyer_id
        self.seller_id = seller_id

    @ui.button(label="🔓 Release Funds", style=discord.ButtonStyle.success, custom_id="rel_btn")
    async def release_btn(self, interaction: discord.Interaction, button: ui.Button):
        trade = db_get_trade(interaction.channel.id)
        if not trade:
            await interaction.response.send_message("❌ No trade record found. Contact admin.", ephemeral=True)
            return
        if trade['status'] == 'released':
            await interaction.response.send_message("⚠️ Funds already released.", ephemeral=True)
            return

        buyer_id = trade['buyer_id']
        seller_id = trade['seller_id']
        amount = trade['amount']
        currency = trade.get('currency', 'LTC')
        network = trade.get('network', 'Litecoin')
        cfg = CURRENCIES.get(currency, CURRENCIES['LTC'])

        if buyer_id is None:
            await interaction.response.send_message("❌ Trade not fully initialised. Contact admin.", ephemeral=True)
            return
        # ONLY the Buyer can click Release
        if interaction.user.id != buyer_id:
            await interaction.response.send_message("❌ Only the **Buyer** can release funds.", ephemeral=True)
            return
        if seller_id is None:
            await interaction.response.send_message("❌ No seller on record. Contact admin.", ephemeral=True)
            return

        await interaction.response.send_message(
            f"✅ Buyer approved release. Asking **Seller** for their {cfg['symbol']} wallet address..."
        )

        # Only the Seller can provide their address
        def seller_only(m):
            return m.channel == interaction.channel and m.author.id == seller_id

        try:
            await interaction.channel.send(
                f"📋 <@{seller_id}> please paste your **{cfg['name']} ({cfg['network']}) Wallet Address**:"
            )
            msg = await bot.wait_for('message', check=seller_only, timeout=120)
            target_addr = msg.content.strip()

            confirm_embed = discord.Embed(color=0xe67e22)
            confirm_embed.set_author(name="• Confirm Payout")
            confirm_embed.add_field(name="Amount", value=f"`{amount} {cfg['symbol']}`", inline=True)
            confirm_embed.add_field(name="Currency", value=f"{cfg['emoji']} {cfg['name']}", inline=True)
            confirm_embed.add_field(name="Network", value=f"`{cfg['network']}`", inline=True)
            confirm_embed.add_field(name="To Address", value=f"`{target_addr}`", inline=False)
            confirm_embed.add_field(
                name="\u200b",
                value=f"<@{seller_id}> type `CONFIRM` to proceed or `CANCEL` to abort.",
                inline=False
            )
            await interaction.channel.send(embed=confirm_embed)

            def confirm_check(m):
                return m.channel == interaction.channel and m.author.id == seller_id and m.content.upper() in ['CONFIRM', 'CANCEL']

            confirm_msg = await bot.wait_for('message', check=confirm_check, timeout=60)
            if confirm_msg.content.upper() == 'CANCEL':
                await interaction.followup.send("❌ Payout cancelled. Click Release to try again.")
                return

            resp = requests.post(
                'https://api.oxapay.com/v1/payout',
                json={
                    "address": target_addr,
                    "amount": float(amount),
                    "currency": cfg['pay_currency'],
                    "network": network,
                    "description": f"TMM-{interaction.channel.id}",
                    "callback_url": "https://worker-production-4ae9.up.railway.app/payment_webhook"
                },
                headers={
                    'payout_api_key': os.getenv("OXA_PAYOUT_KEY"),
                    'Content-Type': 'application/json'
                },
                timeout=30
            )

            raw = resp.text.strip()
            if not raw:
                await interaction.followup.send(f"❌ Empty API response (HTTP {resp.status_code}). Funds **safe**. Contact admin.")
                return
            try:
                res = resp.json()
            except Exception:
                await interaction.followup.send(f"❌ Invalid API response.\n```{raw[:300]}```\nFunds **safe**. Contact admin.")
                return

            if res.get('status') == 200:
                track_id = res.get('data', {}).get('track_id', 'N/A')
                payout_status = res.get('data', {}).get('status', 'Processing')
                db_mark_released(interaction.channel.id)
                db_log_payout(interaction.channel.id, track_id, target_addr, amount, currency, payout_status)

                embed = discord.Embed(color=0x2ecc71)
                embed.set_author(name="• Funds Released")
                embed.add_field(name="Amount", value=f"`{amount} {cfg['symbol']}`", inline=True)
                embed.add_field(name="Track ID", value=f"`{track_id}`", inline=True)
                embed.add_field(name="Network", value=f"`{cfg['network']}`", inline=True)
                embed.add_field(name="To", value=f"`{target_addr}`", inline=False)
                embed.add_field(name="Status", value=f"`{payout_status}`", inline=False)
                embed.set_footer(text="Save your Track ID for any disputes.")
                await interaction.followup.send(embed=embed)
            else:
                err_msg = res.get('error', {}).get('message') or res.get('message', 'Unknown')
                await interaction.followup.send(
                    f"❌ Payout rejected (code `{res.get('status')}`):\n> {err_msg}\n\nFunds are **safe**. Contact admin."
                )
        except asyncio.TimeoutError:
            await interaction.followup.send("⏰ Timed out. Funds are **safe**. Click Release to try again.")
        except requests.exceptions.Timeout:
            await interaction.followup.send("❌ Request timed out. Funds **safe**. Try again or contact admin.")
        except Exception as e:
            await interaction.followup.send(f"❌ Unexpected error: `{e}`\nFunds are **safe**. Contact admin.")
            print(f"RELEASE EXCEPTION | chan={interaction.channel.id} | {e}")

# ============================================================
# BOT
# ============================================================

class TMM_Bot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.all())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        db_init()
        self.add_view(TMM_Panel())
        self.add_view(ReleaseAction())
        await self.tree.sync()

    async def on_ready(self):
        print(f"✅ Logged in as {self.user} (ID: {self.user.id})")
        print(f"   OXA_API_KEY    : {'SET' if os.getenv('OXA_API_KEY') else '❌ MISSING'}")
        print(f"   OXA_PAYOUT_KEY : {'SET' if os.getenv('OXA_PAYOUT_KEY') else '❌ MISSING'}")
        print(f"   DB             : {DB_PATH}")
        await self.recover_pending_trades()

    async def recover_pending_trades(self):
        with db_connect() as conn:
            rows = conn.execute("SELECT * FROM trades WHERE status = 'awaiting_release'").fetchall()
        for row in rows:
            try:
                channel = self.get_channel(row['channel_id']) or await self.fetch_channel(row['channel_id'])
                if not channel:
                    continue
                cfg = CURRENCIES.get(row['currency'], CURRENCIES['LTC'])
                embed = discord.Embed(color=0xe67e22)
                embed.set_author(name="• Bot Restarted — Funds Safe")
                embed.description = (
                    f"The bot restarted but your funds are **safe**.\n\n"
                    f"**Amount:** `{row['amount']} {cfg['symbol']}`\n"
                    f"**Network:** `{cfg['network']}`\n\n"
                    "The Release button below is active and ready."
                )
                await channel.send(
                    embed=embed,
                    view=ReleaseAction(buyer_id=row['buyer_id'], seller_id=row['seller_id'])
                )
            except Exception as e:
                print(f"RECOVERY ERROR | chan={row['channel_id']} | {e}")

bot = TMM_Bot()

@bot.tree.command(name="tmm_setup", description="Deploy the TMM escrow panel.")
async def tmm_setup(interaction: discord.Interaction):
    embed = discord.Embed(color=0x2b2d31)
    embed.set_author(name="TMM Auto Middleman")
    embed.description = (
        "> - Read our ToS before using the bot: <#1497185860981096589>\n\n"
        "## Fees\n"
        "> - Deals $50+: $1\n"
        "> - __Deals under $50 are **FREE**__"
    )
    embed.add_field(name="<:ltc:1497271062008954910> Litecoin", value="Network: **Litecoin**", inline=True)
    embed.add_field(name="<:usdtc:1497271116950011935> USDT (BEP-20)", value="Network: **BEP20**", inline=True)
    embed.add_field(name="<:btc:1497270914218201270> Bitcoin", value="Network: **Bitcoin**", inline=True)
    embed.add_field(name="<:ethirum:1497271006937485332> Ethereum", value="Network: **Ethereum**", inline=True)
    embed.add_field(name="<:usdtc:1497271116950011935> USDT (TRC-20)", value="Network: **TRC20**", inline=True)
    await interaction.channel.send(embed=embed, view=TMM_Panel())
    await interaction.response.send_message("✅ TMM panel deployed.", ephemeral=True)

@bot.tree.command(name="tmm_lookup", description="Admin: look up a trade by channel ID.")
@app_commands.default_permissions(administrator=True)
async def tmm_lookup(interaction, channel_id: str):
    trade = db_get_trade(int(channel_id))
    if not trade:
        await interaction.response.send_message("❌ No trade found.", ephemeral=True)
        return
    cfg = CURRENCIES.get(trade['currency'], CURRENCIES['LTC'])
    embed = discord.Embed(color=0x3498db)
    embed.set_author(name="• Trade Record")
    embed.add_field(name="Channel", value=f"`{trade['channel_id']}`", inline=True)
    embed.add_field(name="Amount", value=f"`{trade['amount']} {cfg['symbol']}`", inline=True)
    embed.add_field(name="Currency", value=f"{cfg['emoji']} {cfg['name']}", inline=True)
    embed.add_field(name="Network", value=f"`{trade['network']}`", inline=True)
    embed.add_field(name="Status", value=f"`{trade['status']}`", inline=True)
    embed.add_field(name="Buyer ID", value=f"`{trade['buyer_id']}`", inline=True)
    embed.add_field(name="Seller ID", value=f"`{trade['seller_id']}`", inline=True)
    await interaction.response.send_message(embed=embed, ephemeral=True)

@bot.tree.command(name="tmm_payouts", description="Admin: view recent payout log.")
@app_commands.default_permissions(administrator=True)
async def tmm_payouts(interaction):
    with db_connect() as conn:
        rows = conn.execute("SELECT * FROM payout_log ORDER BY created_at DESC LIMIT 10").fetchall()
    if not rows:
        await interaction.response.send_message("No payouts logged yet.", ephemeral=True)
        return
    embed = discord.Embed(color=0x2ecc71)
    embed.set_author(name="• Recent Payouts")
    for row in rows:
        cfg = CURRENCIES.get(row['currency'], CURRENCIES['LTC'])
        embed.add_field(
            name=f"{cfg['emoji']} Track: {row['track_id']}",
            value=(
                f"Chan: `{row['channel_id']}`\n"
                f"Amount: `{row['amount']} {cfg['symbol']}`\n"
                f"To: `{row['address']}`\n"
                f"Status: `{row['status']}`"
            ),
            inline=False
        )
    await interaction.response.send_message(embed=embed, ephemeral=True)

# ============================================================
# LAUNCH
# ============================================================

threading.Thread(
    target=lambda: app.run(host='0.0.0.0', port=int(os.getenv("PORT", 5000))),
    daemon=True
).start()

bot.run(os.getenv("DISCORD_TOKEN"))
